package com.eventprocessor.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Represents a raw event ingested from a Kafka topic.
 *
 * Events are the fundamental unit of data flowing through the pipeline.
 * Each event carries a source identifier, a type classification, a timestamp,
 * an optional severity, and an arbitrary payload map for domain-specific fields.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class Event {

    @JsonProperty("id")
    private String id;

    @JsonProperty("source")
    private String source;

    @JsonProperty("type")
    private String type;

    @JsonProperty("timestamp")
    private Instant timestamp;

    @JsonProperty("severity")
    private String severity;

    @JsonProperty("payload")
    private Map<String, Object> payload;

    @JsonProperty("metadata")
    private Map<String, String> metadata;

    public Event() {
        this.id = UUID.randomUUID().toString();
        this.timestamp = Instant.now();
        this.payload = new HashMap<>();
        this.metadata = new HashMap<>();
    }

    public Event(String source, String type, Map<String, Object> payload) {
        this();
        this.source = source;
        this.type = type;
        if (payload != null) {
            this.payload = new HashMap<>(payload);
        }
    }

    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public String getSource() {
        return source;
    }

    public void setSource(String source) {
        this.source = source;
    }

    public String getType() {
        return type;
    }

    public void setType(String type) {
        this.type = type;
    }

    public Instant getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(Instant timestamp) {
        this.timestamp = timestamp;
    }

    public String getSeverity() {
        return severity;
    }

    public void setSeverity(String severity) {
        this.severity = severity;
    }

    public Map<String, Object> getPayload() {
        return payload;
    }

    public void setPayload(Map<String, Object> payload) {
        this.payload = payload != null ? new HashMap<>(payload) : new HashMap<>();
    }

    public Map<String, String> getMetadata() {
        return metadata;
    }

    public void setMetadata(Map<String, String> metadata) {
        this.metadata = metadata != null ? new HashMap<>(metadata) : new HashMap<>();
    }

    /**
     * Retrieves a nested field value using dot-notation (e.g., "payload.metric_name").
     * Supports traversal into the payload map and metadata map.
     */
    public Object getFieldValue(String dotPath) {
        if (dotPath == null || dotPath.isEmpty()) {
            return null;
        }

        String[] parts = dotPath.split("\\.", 2);
        String root = parts[0];

        switch (root) {
            case "id":
                return id;
            case "source":
                return source;
            case "type":
                return type;
            case "timestamp":
                return timestamp != null ? timestamp.toString() : null;
            case "severity":
                return severity;
            case "payload":
                if (parts.length > 1) {
                    return resolveNestedField(payload, parts[1]);
                }
                return payload;
            case "metadata":
                if (parts.length > 1) {
                    return metadata != null ? metadata.get(parts[1]) : null;
                }
                return metadata;
            default:
                return null;
        }
    }

    @SuppressWarnings("unchecked")
    private Object resolveNestedField(Map<String, Object> map, String path) {
        if (map == null) {
            return null;
        }
        String[] parts = path.split("\\.", 2);
        Object value = map.get(parts[0]);
        if (parts.length == 1 || value == null) {
            return value;
        }
        if (value instanceof Map) {
            return resolveNestedField((Map<String, Object>) value, parts[1]);
        }
        return null;
    }

    public Map<String, Object> toMap() {
        Map<String, Object> map = new HashMap<>();
        map.put("id", id);
        map.put("source", source);
        map.put("type", type);
        map.put("timestamp", timestamp != null ? timestamp.toString() : null);
        map.put("severity", severity);
        map.put("payload", payload != null ? Collections.unmodifiableMap(payload) : Collections.emptyMap());
        map.put("metadata", metadata != null ? Collections.unmodifiableMap(metadata) : Collections.emptyMap());
        return map;
    }

    @Override
    public String toString() {
        return "Event{id='" + id + "', source='" + source + "', type='" + type
                + "', severity='" + severity + "', timestamp=" + timestamp + '}';
    }
}
