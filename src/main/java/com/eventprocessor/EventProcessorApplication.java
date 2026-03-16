package com.eventprocessor;

import com.eventprocessor.alerting.AlertManager;
import com.eventprocessor.api.ApiServer;
import com.eventprocessor.engine.EventClassifier;
import com.eventprocessor.engine.EventEnricher;
import com.eventprocessor.engine.RuleEngine;
import com.eventprocessor.kafka.EventConsumer;
import com.eventprocessor.metrics.PipelineMetrics;
import com.eventprocessor.model.Event;
import com.eventprocessor.model.ProcessedEvent;
import com.eventprocessor.storage.ElasticsearchWriter;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.util.*;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Main entry point for the Real-Time Event Stream Processor.
 *
 * Orchestrates the full pipeline lifecycle:
 *   1. Load configuration from application.yaml
 *   2. Initialize the rule engine from rules.yaml
 *   3. Start the Elasticsearch writer and ensure index templates
 *   4. Start the alert manager
 *   5. Start the REST API server
 *   6. Start Kafka consumer(s) with the processing callback
 *   7. Register shutdown hook for graceful teardown
 *
 * The processing callback wired into the Kafka consumer performs:
 *   classify -> enrich -> alert evaluate -> ES index
 * for each batch of consumed events.
 */
public class EventProcessorApplication {

    private static final Logger log = LoggerFactory.getLogger(EventProcessorApplication.class);

    private final Map<String, Object> config;
    private EventConsumer eventConsumer;
    private ElasticsearchWriter esWriter;
    private AlertManager alertManager;
    private ApiServer apiServer;
    private PipelineMetrics metrics;
    private ExecutorService consumerExecutor;
    private final CountDownLatch shutdownLatch = new CountDownLatch(1);

    @SuppressWarnings("unchecked")
    public EventProcessorApplication(String configPath) throws Exception {
        ObjectMapper yamlMapper = new ObjectMapper(new YAMLFactory());
        this.config = yamlMapper.readValue(new File(configPath), Map.class);
        log.info("Configuration loaded from {}", configPath);
    }

    @SuppressWarnings("unchecked")
    public void start() throws Exception {
        log.info("=== Real-Time Event Stream Processor ===");
        log.info("Starting pipeline initialization...");

        // 1. Metrics
        metrics = new PipelineMetrics();
        log.info("[1/6] Metrics collector initialized");

        // 2. Rule engine
        String rulesPath = resolveConfigPath("config/rules.yaml");
        RuleEngine ruleEngine = new RuleEngine(rulesPath);
        EventClassifier classifier = new EventClassifier(ruleEngine);
        EventEnricher enricher = new EventEnricher(ruleEngine);
        log.info("[2/6] Rule engine loaded: {} rules", ruleEngine.getRuleCount());

        // 3. Elasticsearch writer
        Map<String, Object> esConfig = config.containsKey("elasticsearch")
                ? (Map<String, Object>) config.get("elasticsearch")
                : new HashMap<>();
        // Override from environment variables if present
        String esHostsEnv = System.getenv("ELASTICSEARCH_HOSTS");
        if (esHostsEnv != null && !esHostsEnv.isEmpty()) {
            esConfig.put("hosts", Arrays.asList(esHostsEnv));
        }
        esWriter = new ElasticsearchWriter(esConfig, metrics);
        esWriter.start();
        log.info("[3/6] Elasticsearch writer started");

        // 4. Alert manager
        alertManager = new AlertManager(ruleEngine, metrics);
        log.info("[4/6] Alert manager initialized: {} alert rules", alertManager.getAlertRuleCount());

        // 5. API server
        Map<String, Object> apiConfig = config.containsKey("api")
                ? (Map<String, Object>) config.get("api")
                : new HashMap<>();
        int port = toInt(apiConfig.getOrDefault("port", 8080));
        String host = (String) apiConfig.getOrDefault("host", "0.0.0.0");
        apiServer = new ApiServer(port, host, metrics, esWriter, alertManager);
        log.info("[5/6] API server started on {}:{}", host, port);

        // 6. Kafka consumer
        Map<String, Object> kafkaConfig = config.containsKey("kafka")
                ? (Map<String, Object>) config.get("kafka")
                : new HashMap<>();
        // Override from environment variables if present
        String kafkaBootstrapEnv = System.getenv("KAFKA_BOOTSTRAP_SERVERS");
        if (kafkaBootstrapEnv != null && !kafkaBootstrapEnv.isEmpty()) {
            kafkaConfig.put("bootstrap-servers", kafkaBootstrapEnv);
        }

        eventConsumer = new EventConsumer(kafkaConfig, metrics);
        eventConsumer.setEventProcessor(batch -> processBatch(batch, classifier, enricher));

        consumerExecutor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "kafka-consumer");
            t.setDaemon(false);
            return t;
        });
        consumerExecutor.submit(eventConsumer);
        log.info("[6/6] Kafka consumer started");

        log.info("=== Pipeline fully initialized and running ===");
        log.info("API endpoints:");
        log.info("  GET http://{}:{}/events/search?type=&severity=&keyword=", host, port);
        log.info("  GET http://{}:{}/alerts?severity=&limit=", host, port);
        log.info("  GET http://{}:{}/health", host, port);
        log.info("  GET http://{}:{}/metrics", host, port);
        log.info("  GET http://{}:{}/metrics/json", host, port);

        // Register shutdown hook
        Runtime.getRuntime().addShutdownHook(new Thread(this::shutdown, "shutdown-hook"));
    }

    /**
     * Core processing pipeline: classify -> enrich -> alert -> index.
     */
    private void processBatch(List<Event> batch, EventClassifier classifier, EventEnricher enricher) {
        long batchStart = System.nanoTime();
        List<ProcessedEvent> processed = new ArrayList<>(batch.size());

        for (Event event : batch) {
            try {
                // Classify
                ProcessedEvent pe = classifier.classify(event);

                // Enrich
                enricher.enrich(pe);

                // Alert evaluation
                alertManager.evaluate(pe);

                processed.add(pe);
            } catch (Exception e) {
                log.error("Error processing event {}: {}", event.getId(), e.getMessage(), e);
            }
        }

        // Bulk index to Elasticsearch
        if (!processed.isEmpty()) {
            esWriter.indexBatch(processed);
            metrics.recordProcessed(processed.size());
        }

        long batchLatencyMs = (System.nanoTime() - batchStart) / 1_000_000;
        metrics.recordProcessingLatency(batchLatencyMs);

        if (log.isDebugEnabled()) {
            log.debug("Processed batch: {} events in {}ms", processed.size(), batchLatencyMs);
        }
    }

    /**
     * Graceful shutdown: stop consumer, flush ES, stop API.
     */
    @SuppressWarnings("unchecked")
    public void shutdown() {
        log.info("Initiating graceful shutdown...");

        Map<String, Object> pipelineConfig = config.containsKey("pipeline")
                ? (Map<String, Object>) config.get("pipeline")
                : new HashMap<>();
        long timeoutMs = toLong(pipelineConfig.getOrDefault("shutdown-timeout-ms", 10000));

        // 1. Stop Kafka consumer (stops producing new work)
        if (eventConsumer != null) {
            eventConsumer.shutdown();
        }

        // 2. Shutdown consumer executor
        if (consumerExecutor != null) {
            consumerExecutor.shutdown();
            try {
                if (!consumerExecutor.awaitTermination(timeoutMs, TimeUnit.MILLISECONDS)) {
                    consumerExecutor.shutdownNow();
                }
            } catch (InterruptedException e) {
                consumerExecutor.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }

        // 3. Flush and close Elasticsearch writer
        if (esWriter != null) {
            esWriter.shutdown();
        }

        // 4. Stop API server
        if (apiServer != null) {
            apiServer.shutdown();
        }

        log.info("Shutdown complete. Final metrics:");
        if (metrics != null) {
            log.info("  Events consumed:  {}", metrics.getEventsConsumed());
            log.info("  Events processed: {}", metrics.getEventsProcessed());
            log.info("  Events indexed:   {}", metrics.getEventsIndexed());
            log.info("  Alerts fired:     {}", metrics.getAlertsFired());
            log.info("  Uptime:           {}s", metrics.getUptimeSeconds());
        }

        shutdownLatch.countDown();
    }

    public void awaitShutdown() throws InterruptedException {
        shutdownLatch.await();
    }

    private String resolveConfigPath(String relativePath) {
        // Check for file relative to working directory
        File f = new File(relativePath);
        if (f.exists()) return f.getAbsolutePath();

        // Check relative to jar location
        String jarDir = new File(EventProcessorApplication.class.getProtectionDomain()
                .getCodeSource().getLocation().getPath()).getParent();
        f = new File(jarDir, relativePath);
        if (f.exists()) return f.getAbsolutePath();

        // Fallback
        return relativePath;
    }

    private static int toInt(Object obj) {
        if (obj instanceof Number) return ((Number) obj).intValue();
        try { return Integer.parseInt(String.valueOf(obj)); } catch (Exception e) { return 0; }
    }

    private static long toLong(Object obj) {
        if (obj instanceof Number) return ((Number) obj).longValue();
        try { return Long.parseLong(String.valueOf(obj)); } catch (Exception e) { return 0; }
    }

    public static void main(String[] args) {
        String configPath = args.length > 0 ? args[0] : "config/application.yaml";

        try {
            EventProcessorApplication app = new EventProcessorApplication(configPath);
            app.start();
            app.awaitShutdown();
        } catch (Exception e) {
            log.error("Fatal error starting Event Stream Processor", e);
            System.exit(1);
        }
    }
}
