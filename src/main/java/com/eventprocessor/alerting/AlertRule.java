package com.eventprocessor.alerting;

/**
 * Configuration for an alert rule derived from a processing rule's alert block.
 *
 * Defines the threshold count, the sliding window duration, and the deduplication
 * cooldown period. Alert rules are keyed by their source processing rule ID.
 */
public class AlertRule {

    private final String ruleId;
    private final String ruleName;
    private final String severity;
    private final int threshold;
    private final int windowSeconds;
    private final int cooldownSeconds;
    private final String messageTemplate;

    public AlertRule(String ruleId, String ruleName, String severity,
                     int threshold, int windowSeconds, int cooldownSeconds,
                     String messageTemplate) {
        this.ruleId = ruleId;
        this.ruleName = ruleName;
        this.severity = severity;
        this.threshold = threshold;
        this.windowSeconds = windowSeconds;
        this.cooldownSeconds = cooldownSeconds;
        this.messageTemplate = messageTemplate;
    }

    public String getRuleId() { return ruleId; }
    public String getRuleName() { return ruleName; }
    public String getSeverity() { return severity; }
    public int getThreshold() { return threshold; }
    public int getWindowSeconds() { return windowSeconds; }
    public int getCooldownSeconds() { return cooldownSeconds; }
    public String getMessageTemplate() { return messageTemplate; }

    /**
     * Render the alert message by substituting template placeholders.
     */
    public String renderMessage(String source) {
        if (messageTemplate == null) {
            return "Alert triggered for rule " + ruleId;
        }
        return messageTemplate
                .replace("{threshold}", String.valueOf(threshold))
                .replace("{window}", String.valueOf(windowSeconds))
                .replace("{source}", source != null ? source : "unknown");
    }

    @Override
    public String toString() {
        return "AlertRule{ruleId='" + ruleId + "', threshold=" + threshold
                + ", window=" + windowSeconds + "s, cooldown=" + cooldownSeconds + "s}";
    }
}
