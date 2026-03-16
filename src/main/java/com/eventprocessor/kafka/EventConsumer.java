package com.eventprocessor.kafka;

import com.eventprocessor.metrics.PipelineMetrics;
import com.eventprocessor.model.Event;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/**
 * Kafka consumer with partition-aware processing, manual offset management,
 * and graceful rebalance handling.
 *
 * Implements ConsumerRebalanceListener to commit offsets before partitions
 * are revoked, ensuring at-least-once semantics across rebalances. The consumer
 * loop runs on a dedicated thread and delegates event batches to a configurable
 * processing callback.
 */
public class EventConsumer implements Runnable, ConsumerRebalanceListener {

    private static final Logger log = LoggerFactory.getLogger(EventConsumer.class);

    private final KafkaConsumer<String, Event> consumer;
    private final List<String> topics;
    private final OffsetTracker offsetTracker;
    private final PipelineMetrics metrics;
    private final AtomicBoolean running;
    private final int commitIntervalRecords;

    private Consumer<List<Event>> eventProcessor;
    private int recordsSinceLastCommit;

    public EventConsumer(Map<String, Object> config, PipelineMetrics metrics) {
        this.metrics = metrics;
        this.offsetTracker = new OffsetTracker();
        this.running = new AtomicBoolean(false);
        this.recordsSinceLastCommit = 0;
        this.commitIntervalRecords = 200;

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                config.getOrDefault("bootstrap-servers", "localhost:9092"));
        props.put(ConsumerConfig.GROUP_ID_CONFIG,
                getNestedString(config, "consumer", "group-id", "event-processor-group"));
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
                getNestedString(config, "consumer", "auto-offset-reset", "earliest"));
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG,
                getNestedString(config, "consumer", "max-poll-records", "500"));
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG,
                getNestedString(config, "consumer", "max-poll-interval-ms", "300000"));
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG,
                getNestedString(config, "consumer", "session-timeout-ms", "30000"));
        props.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG,
                getNestedString(config, "consumer", "fetch-min-bytes", "1"));
        props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG,
                getNestedString(config, "consumer", "fetch-max-wait-ms", "500"));
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, EventDeserializer.class.getName());

        this.consumer = new KafkaConsumer<>(props);

        this.topics = extractTopics(config);
        log.info("Kafka consumer configured: group={}, topics={}, bootstrap={}",
                props.get(ConsumerConfig.GROUP_ID_CONFIG), topics,
                props.get(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG));
    }

    public void setEventProcessor(Consumer<List<Event>> processor) {
        this.eventProcessor = processor;
    }

    @Override
    public void run() {
        running.set(true);
        log.info("Event consumer starting, subscribing to topics: {}", topics);

        try {
            consumer.subscribe(topics, this);

            while (running.get()) {
                ConsumerRecords<String, Event> records = consumer.poll(Duration.ofMillis(1000));

                if (records.isEmpty()) {
                    continue;
                }

                List<Event> batch = new ArrayList<>(records.count());

                for (ConsumerRecord<String, Event> record : records) {
                    Event event = record.value();
                    if (event == null) {
                        log.debug("Skipping null event at {}:{}", record.partition(), record.offset());
                        continue;
                    }

                    // Attach Kafka metadata
                    event.getMetadata().put("kafka_topic", record.topic());
                    event.getMetadata().put("kafka_partition", String.valueOf(record.partition()));
                    event.getMetadata().put("kafka_offset", String.valueOf(record.offset()));

                    batch.add(event);
                    offsetTracker.markProcessed(
                            new TopicPartition(record.topic(), record.partition()),
                            record.offset()
                    );
                }

                if (!batch.isEmpty()) {
                    metrics.recordConsumed(batch.size());

                    try {
                        if (eventProcessor != null) {
                            eventProcessor.accept(batch);
                        }
                    } catch (Exception e) {
                        log.error("Error processing batch of {} events: {}", batch.size(), e.getMessage(), e);
                        // Continue consuming -- at-least-once means we may reprocess on restart
                    }
                }

                recordsSinceLastCommit += records.count();
                if (recordsSinceLastCommit >= commitIntervalRecords) {
                    offsetTracker.commitSync(consumer);
                    recordsSinceLastCommit = 0;
                }
            }
        } catch (WakeupException e) {
            if (running.get()) {
                log.error("Unexpected WakeupException", e);
            } else {
                log.info("Consumer wakeup for shutdown");
            }
        } catch (Exception e) {
            log.error("Fatal consumer error", e);
        } finally {
            try {
                if (offsetTracker.hasPendingOffsets()) {
                    offsetTracker.commitSync(consumer);
                }
            } catch (Exception e) {
                log.warn("Failed to commit offsets on shutdown: {}", e.getMessage());
            }
            consumer.close();
            log.info("Kafka consumer closed");
        }
    }

    /**
     * Signal the consumer to stop and wake it up from any blocking poll.
     */
    public void shutdown() {
        log.info("Shutting down event consumer...");
        running.set(false);
        consumer.wakeup();
    }

    public boolean isRunning() {
        return running.get();
    }

    // --- ConsumerRebalanceListener ---

    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        log.info("Partitions revoked: {}", partitions);
        if (offsetTracker.hasPendingOffsets()) {
            try {
                offsetTracker.commitSync(consumer);
                log.info("Committed pending offsets before rebalance");
            } catch (Exception e) {
                log.warn("Failed to commit offsets during rebalance: {}", e.getMessage());
            }
        }
        offsetTracker.revokePartitions(partitions);
    }

    @Override
    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
        log.info("Partitions assigned: {}", partitions);
        metrics.updateAssignedPartitions(partitions.size());
    }

    // --- Helpers ---

    @SuppressWarnings("unchecked")
    private List<String> extractTopics(Map<String, Object> config) {
        Object consumerConfig = config.get("consumer");
        if (consumerConfig instanceof Map) {
            Object topics = ((Map<String, Object>) consumerConfig).get("topics");
            if (topics instanceof List) {
                return (List<String>) topics;
            }
        }
        return Collections.singletonList("raw-events");
    }

    @SuppressWarnings("unchecked")
    private String getNestedString(Map<String, Object> config, String section, String key, String defaultVal) {
        Object sectionObj = config.get(section);
        if (sectionObj instanceof Map) {
            Object val = ((Map<String, Object>) sectionObj).get(key);
            if (val != null) {
                return String.valueOf(val);
            }
        }
        return defaultVal;
    }
}
