package com.eventprocessor.engine;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * A processing rule loaded from rules.yaml.
 *
 * Each rule defines a set of conditions that must all match (AND logic) for the rule
 * to fire. When matched, the rule applies a severity classification, a category tag,
 * enrichment fields, and optionally triggers alert evaluation.
 */
public class Rule {

    private String id;
    private String name;
    private String description;
    private String category;
    private String severity;
    private List<Condition> conditions = new ArrayList<>();
    private Map<String, String> enrichments = new HashMap<>();
    private AlertConfig alertConfig;

    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public String getDescription() {
        return description;
    }

    public void setDescription(String description) {
        this.description = description;
    }

    public String getCategory() {
        return category;
    }

    public void setCategory(String category) {
        this.category = category;
    }

    public String getSeverity() {
        return severity;
    }

    public void setSeverity(String severity) {
        this.severity = severity;
    }

    public List<Condition> getConditions() {
        return conditions;
    }

    public void setConditions(List<Condition> conditions) {
        this.conditions = conditions;
    }

    public Map<String, String> getEnrichments() {
        return enrichments;
    }

    public void setEnrichments(Map<String, String> enrichments) {
        this.enrichments = enrichments;
    }

    public AlertConfig getAlertConfig() {
        return alertConfig;
    }

    public void setAlertConfig(AlertConfig alertConfig) {
        this.alertConfig = alertConfig;
    }

    public boolean hasAlertConfig() {
        return alertConfig != null && alertConfig.isEnabled();
    }

    @Override
    public String toString() {
        return "Rule{id='" + id + "', name='" + name + "', severity='" + severity + "'}";
    }

    /**
     * A single condition within a rule. All conditions in a rule use AND logic.
     */
    public static class Condition {
        private String field;
        private String operator;
        private String value;

        public Condition() {}

        public Condition(String field, String operator, String value) {
            this.field = field;
            this.operator = operator;
            this.value = value;
        }

        public String getField() {
            return field;
        }

        public void setField(String field) {
            this.field = field;
        }

        public String getOperator() {
            return operator;
        }

        public void setOperator(String operator) {
            this.operator = operator;
        }

        public String getValue() {
            return value;
        }

        public void setValue(String value) {
            this.value = value;
        }

        @Override
        public String toString() {
            return field + " " + operator + " " + value;
        }
    }

    /**
     * Alert configuration embedded within a rule definition.
     */
    public static class AlertConfig {
        private boolean enabled;
        private int threshold;
        private int windowSeconds;
        private int cooldownSeconds;
        private String message;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public int getThreshold() {
            return threshold;
        }

        public void setThreshold(int threshold) {
            this.threshold = threshold;
        }

        public int getWindowSeconds() {
            return windowSeconds;
        }

        public void setWindowSeconds(int windowSeconds) {
            this.windowSeconds = windowSeconds;
        }

        public int getCooldownSeconds() {
            return cooldownSeconds;
        }

        public void setCooldownSeconds(int cooldownSeconds) {
            this.cooldownSeconds = cooldownSeconds;
        }

        public String getMessage() {
            return message;
        }

        public void setMessage(String message) {
            this.message = message;
        }
    }
}
