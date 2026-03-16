package com.eventprocessor.kafka;

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Manages manual offset commits for at-least-once delivery semantics.
 *
 * Tracks the highest successfully-processed offset per partition and commits
 * them synchronously on demand. This ensures that offsets are only committed
 * after the corresponding events have been fully processed and indexed,
 * preventing data loss during consumer restarts or rebalances.
 */
public class OffsetTracker {

    private static final Logger log = LoggerFactory.getLogger(OffsetTracker.class);

    private final ConcurrentHashMap<TopicPartition, Long> processedOffsets;

    public OffsetTracker() {
        this.processedOffsets = new ConcurrentHashMap<>();
    }

    /**
     * Record that a message at the given partition and offset has been fully processed.
     */
    public void markProcessed(TopicPartition partition, long offset) {
        processedOffsets.merge(partition, offset, Math::max);
    }

    /**
     * Commit all tracked offsets synchronously.
     * Offset committed is processed_offset + 1, as Kafka commits the *next* offset to read.
     *
     * @param consumer the Kafka consumer to commit through
     * @return number of partitions committed
     */
    public <K, V> int commitSync(KafkaConsumer<K, V> consumer) {
        if (processedOffsets.isEmpty()) {
            return 0;
        }

        Map<TopicPartition, OffsetAndMetadata> toCommit = new HashMap<>();
        for (Map.Entry<TopicPartition, Long> entry : processedOffsets.entrySet()) {
            toCommit.put(entry.getKey(), new OffsetAndMetadata(entry.getValue() + 1));
        }

        try {
            consumer.commitSync(toCommit);
            int committed = toCommit.size();
            processedOffsets.clear();
            log.debug("Committed offsets for {} partitions", committed);
            return committed;
        } catch (Exception e) {
            log.error("Failed to commit offsets: {}", e.getMessage(), e);
            throw e;
        }
    }

    /**
     * Clear tracked offsets for partitions that are being revoked during a rebalance.
     */
    public void revokePartitions(java.util.Collection<TopicPartition> partitions) {
        for (TopicPartition tp : partitions) {
            processedOffsets.remove(tp);
        }
        log.info("Revoked offset tracking for {} partitions", partitions.size());
    }

    /**
     * Returns the current snapshot of tracked offsets (for metrics/debugging).
     */
    public Map<TopicPartition, Long> getTrackedOffsets() {
        return new HashMap<>(processedOffsets);
    }

    public boolean hasPendingOffsets() {
        return !processedOffsets.isEmpty();
    }
}
