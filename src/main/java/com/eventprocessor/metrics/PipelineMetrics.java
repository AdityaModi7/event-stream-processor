package com.eventprocessor.metrics;

import java.lang.management.ManagementFactory;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * Thread-safe pipeline metrics using atomic counters.
 *
 * Tracks core throughput and health metrics for the event processing pipeline.
 * Exposes both a structured map (for JSON API responses) and a Prometheus-compatible
 * text format for integration with standard monitoring stacks.
 */
public class PipelineMetrics {

    private final LongAdder eventsConsumed = new LongAdder();
    private final LongAdder eventsProcessed = new LongAdder();
    private final LongAdder eventsIndexed = new LongAdder();
    private final LongAdder alertsFired = new LongAdder();
    private final LongAdder deserializationErrors = new LongAdder();
    private final LongAdder backpressureEvents = new LongAdder();
    private final AtomicLong lastProcessingLatencyMs = new AtomicLong(0);
    private final AtomicLong maxProcessingLatencyMs = new AtomicLong(0);
    private final LongAdder totalProcessingLatencyMs = new LongAdder();
    private final AtomicInteger assignedPartitions = new AtomicInteger(0);
    private final Instant startTime = Instant.now();

    public void recordConsumed(int count) {
        eventsConsumed.add(count);
    }

    public void recordProcessed(int count) {
        eventsProcessed.add(count);
    }

    public void recordIndexed(int count) {
        eventsIndexed.add(count);
    }

    public void recordAlertFired() {
        alertsFired.increment();
    }

    public void recordDeserializationError() {
        deserializationErrors.increment();
    }

    public void recordBackpressure() {
        backpressureEvents.increment();
    }

    public void recordProcessingLatency(long latencyMs) {
        lastProcessingLatencyMs.set(latencyMs);
        totalProcessingLatencyMs.add(latencyMs);
        maxProcessingLatencyMs.updateAndGet(current -> Math.max(current, latencyMs));
    }

    public void updateAssignedPartitions(int count) {
        assignedPartitions.set(count);
    }

    // Getters

    public long getEventsConsumed() { return eventsConsumed.sum(); }
    public long getEventsProcessed() { return eventsProcessed.sum(); }
    public long getEventsIndexed() { return eventsIndexed.sum(); }
    public long getAlertsFired() { return alertsFired.sum(); }
    public long getDeserializationErrors() { return deserializationErrors.sum(); }
    public long getBackpressureEvents() { return backpressureEvents.sum(); }
    public long getLastProcessingLatencyMs() { return lastProcessingLatencyMs.get(); }
    public long getMaxProcessingLatencyMs() { return maxProcessingLatencyMs.get(); }
    public int getAssignedPartitions() { return assignedPartitions.get(); }

    public double getAverageProcessingLatencyMs() {
        long processed = eventsProcessed.sum();
        if (processed == 0) return 0.0;
        return (double) totalProcessingLatencyMs.sum() / processed;
    }

    public long getUptimeSeconds() {
        return java.time.Duration.between(startTime, Instant.now()).getSeconds();
    }

    /**
     * Returns metrics as a structured map for JSON serialization.
     */
    public Map<String, Object> toMap() {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("events_consumed_total", eventsConsumed.sum());
        map.put("events_processed_total", eventsProcessed.sum());
        map.put("events_indexed_total", eventsIndexed.sum());
        map.put("alerts_fired_total", alertsFired.sum());
        map.put("deserialization_errors_total", deserializationErrors.sum());
        map.put("backpressure_events_total", backpressureEvents.sum());
        map.put("processing_latency_last_ms", lastProcessingLatencyMs.get());
        map.put("processing_latency_max_ms", maxProcessingLatencyMs.get());
        map.put("processing_latency_avg_ms", getAverageProcessingLatencyMs());
        map.put("assigned_partitions", assignedPartitions.get());
        map.put("uptime_seconds", getUptimeSeconds());
        map.put("jvm_memory_used_mb", getUsedMemoryMb());
        map.put("jvm_memory_max_mb", getMaxMemoryMb());
        return map;
    }

    /**
     * Returns metrics in Prometheus exposition text format.
     */
    public String toPrometheusFormat() {
        StringBuilder sb = new StringBuilder();

        appendMetric(sb, "esp_events_consumed_total", "counter",
                "Total events consumed from Kafka", eventsConsumed.sum());
        appendMetric(sb, "esp_events_processed_total", "counter",
                "Total events processed by rule engine", eventsProcessed.sum());
        appendMetric(sb, "esp_events_indexed_total", "counter",
                "Total events indexed into Elasticsearch", eventsIndexed.sum());
        appendMetric(sb, "esp_alerts_fired_total", "counter",
                "Total alerts fired", alertsFired.sum());
        appendMetric(sb, "esp_deserialization_errors_total", "counter",
                "Total deserialization errors", deserializationErrors.sum());
        appendMetric(sb, "esp_backpressure_events_total", "counter",
                "Total backpressure events", backpressureEvents.sum());
        appendMetric(sb, "esp_processing_latency_last_ms", "gauge",
                "Last batch processing latency in milliseconds", lastProcessingLatencyMs.get());
        appendMetric(sb, "esp_processing_latency_max_ms", "gauge",
                "Maximum processing latency in milliseconds", maxProcessingLatencyMs.get());
        appendMetric(sb, "esp_processing_latency_avg_ms", "gauge",
                "Average processing latency in milliseconds", getAverageProcessingLatencyMs());
        appendMetric(sb, "esp_assigned_partitions", "gauge",
                "Number of assigned Kafka partitions", assignedPartitions.get());
        appendMetric(sb, "esp_uptime_seconds", "gauge",
                "Pipeline uptime in seconds", getUptimeSeconds());
        appendMetric(sb, "esp_jvm_memory_used_mb", "gauge",
                "JVM memory used in megabytes", getUsedMemoryMb());

        return sb.toString();
    }

    private void appendMetric(StringBuilder sb, String name, String type,
                               String help, Number value) {
        sb.append("# HELP ").append(name).append(' ').append(help).append('\n');
        sb.append("# TYPE ").append(name).append(' ').append(type).append('\n');
        sb.append(name).append(' ').append(value).append('\n');
    }

    private long getUsedMemoryMb() {
        Runtime rt = Runtime.getRuntime();
        return (rt.totalMemory() - rt.freeMemory()) / (1024 * 1024);
    }

    private long getMaxMemoryMb() {
        return Runtime.getRuntime().maxMemory() / (1024 * 1024);
    }
}
