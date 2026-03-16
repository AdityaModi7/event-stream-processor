package com.eventprocessor.alerting;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Represents a triggered alert.
 *
 * Alerts are generated when a sliding window counter for a rule exceeds the
 * configured threshold. Each alert captures the rule that triggered it, the
 * event that pushed the count over the threshold, and contextual metadata.
 */
public class Alert {

    private final String id;
    private final String ruleId;
    private final String ruleName;
    private final String severity;
    private final String message;
    private final String triggerEventId;
    private final String source;
    private final Instant timestamp;
    private final int eventCount;
    private final int windowSeconds;

    private Alert(Builder builder) {
        this.id = UUID.randomUUID().toString();
        this.ruleId = builder.ruleId;
        this.ruleName = builder.ruleName;
        this.severity = builder.severity;
        this.message = builder.message;
        this.triggerEventId = builder.triggerEventId;
        this.source = builder.source;
        this.timestamp = Instant.now();
        this.eventCount = builder.eventCount;
        this.windowSeconds = builder.windowSeconds;
    }

    public String getId() { return id; }
    public String getRuleId() { return ruleId; }
    public String getRuleName() { return ruleName; }
    public String getSeverity() { return severity; }
    public String getMessage() { return message; }
    public String getTriggerEventId() { return triggerEventId; }
    public String getSource() { return source; }
    public Instant getTimestamp() { return timestamp; }
    public int getEventCount() { return eventCount; }
    public int getWindowSeconds() { return windowSeconds; }

    public Map<String, Object> toMap() {
        Map<String, Object> map = new HashMap<>();
        map.put("id", id);
        map.put("rule_id", ruleId);
        map.put("rule_name", ruleName);
        map.put("severity", severity);
        map.put("message", message);
        map.put("trigger_event_id", triggerEventId);
        map.put("source", source);
        map.put("timestamp", timestamp.toString());
        map.put("event_count", eventCount);
        map.put("window_seconds", windowSeconds);
        return map;
    }

    @Override
    public String toString() {
        return "Alert{id='" + id + "', rule='" + ruleId + "', severity='" + severity
                + "', source='" + source + "', count=" + eventCount + '}';
    }

    public static class Builder {
        private String ruleId;
        private String ruleName;
        private String severity;
        private String message;
        private String triggerEventId;
        private String source;
        private int eventCount;
        private int windowSeconds;

        public Builder ruleId(String ruleId) { this.ruleId = ruleId; return this; }
        public Builder ruleName(String ruleName) { this.ruleName = ruleName; return this; }
        public Builder severity(String severity) { this.severity = severity; return this; }
        public Builder message(String message) { this.message = message; return this; }
        public Builder triggerEventId(String id) { this.triggerEventId = id; return this; }
        public Builder source(String source) { this.source = source; return this; }
        public Builder eventCount(int count) { this.eventCount = count; return this; }
        public Builder windowSeconds(int seconds) { this.windowSeconds = seconds; return this; }

        public Alert build() {
            return new Alert(this);
        }
    }
}
