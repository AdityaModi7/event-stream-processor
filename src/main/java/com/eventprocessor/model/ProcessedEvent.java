package com.eventprocessor.model;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * An event that has been through the rule engine pipeline.
 *
 * Wraps the original Event and adds classification metadata, enrichment fields,
 * and a list of rule IDs that matched during processing. This is the object
 * that gets indexed into Elasticsearch.
 */
public class ProcessedEvent {

    @JsonProperty("event")
    private final Event event;

    @JsonProperty("classification")
    private String classification;

    @JsonProperty("category")
    private String category;

    @JsonProperty("assignedSeverity")
    private String assignedSeverity;

    @JsonProperty("matchedRuleIds")
    private final List<String> matchedRuleIds;

    @JsonProperty("enrichments")
    private final Map<String, Object> enrichments;

    @JsonProperty("processedAt")
    private final Instant processedAt;

    @JsonProperty("processingLatencyMs")
    private long processingLatencyMs;

    public ProcessedEvent(Event event) {
        this.event = event;
        this.matchedRuleIds = new ArrayList<>();
        this.enrichments = new HashMap<>();
        this.processedAt = Instant.now();
        this.assignedSeverity = event.getSeverity();
    }

    public Event getEvent() {
        return event;
    }

    public String getClassification() {
        return classification;
    }

    public void setClassification(String classification) {
        this.classification = classification;
    }

    public String getCategory() {
        return category;
    }

    public void setCategory(String category) {
        this.category = category;
    }

    public String getAssignedSeverity() {
        return assignedSeverity;
    }

    public void setAssignedSeverity(String assignedSeverity) {
        this.assignedSeverity = assignedSeverity;
    }

    public List<String> getMatchedRuleIds() {
        return matchedRuleIds;
    }

    public void addMatchedRule(String ruleId) {
        this.matchedRuleIds.add(ruleId);
    }

    public Map<String, Object> getEnrichments() {
        return enrichments;
    }

    public void addEnrichment(String key, Object value) {
        this.enrichments.put(key, value);
    }

    public Instant getProcessedAt() {
        return processedAt;
    }

    public long getProcessingLatencyMs() {
        return processingLatencyMs;
    }

    public void setProcessingLatencyMs(long processingLatencyMs) {
        this.processingLatencyMs = processingLatencyMs;
    }

    /**
     * Flattens this ProcessedEvent into a map suitable for Elasticsearch indexing.
     */
    public Map<String, Object> toIndexableMap() {
        Map<String, Object> doc = new HashMap<>();

        // Core event fields (flattened for efficient ES queries)
        doc.put("event_id", event.getId());
        doc.put("source", event.getSource());
        doc.put("type", event.getType());
        doc.put("timestamp", event.getTimestamp() != null ? event.getTimestamp().toString() : null);
        doc.put("original_severity", event.getSeverity());
        doc.put("payload", event.getPayload());
        doc.put("metadata", event.getMetadata());

        // Processing results
        doc.put("classification", classification);
        doc.put("category", category);
        doc.put("severity", assignedSeverity);
        doc.put("matched_rules", matchedRuleIds);
        doc.put("enrichments", enrichments);
        doc.put("processed_at", processedAt.toString());
        doc.put("processing_latency_ms", processingLatencyMs);

        return doc;
    }

    @Override
    public String toString() {
        return "ProcessedEvent{eventId='" + event.getId()
                + "', classification='" + classification
                + "', category='" + category
                + "', severity='" + assignedSeverity
                + "', matchedRules=" + matchedRuleIds + '}';
    }
}
