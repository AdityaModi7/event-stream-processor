package com.eventprocessor.alerting;

import com.eventprocessor.engine.Rule;
import com.eventprocessor.engine.RuleEngine;
import com.eventprocessor.metrics.PipelineMetrics;
import com.eventprocessor.model.ProcessedEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Manages sliding window counters and alert deduplication.
 *
 * For each alert-enabled rule, maintains a circular buffer of event timestamps
 * per source. When the count of events within the sliding window exceeds the
 * threshold, an alert is generated -- subject to the cooldown deduplication
 * window preventing repeat alerts for the same rule+source combination.
 *
 * Thread-safe: all internal state uses concurrent data structures.
 */
public class AlertManager {

    private static final Logger log = LoggerFactory.getLogger(AlertManager.class);

    /** rule_id -> AlertRule config */
    private final Map<String, AlertRule> alertRules;

    /** "rule_id:source" -> list of event timestamps in the current window */
    private final ConcurrentHashMap<String, List<Long>> slidingWindows;

    /** "rule_id:source" -> last alert fire time (epoch ms) for cooldown dedup */
    private final ConcurrentHashMap<String, Long> lastAlertTimes;

    /** Recently fired alerts, kept in memory for API queries */
    private final CopyOnWriteArrayList<Alert> recentAlerts;

    private final PipelineMetrics metrics;
    private final int maxRecentAlerts;

    public AlertManager(RuleEngine ruleEngine, PipelineMetrics metrics) {
        this.metrics = metrics;
        this.alertRules = new HashMap<>();
        this.slidingWindows = new ConcurrentHashMap<>();
        this.lastAlertTimes = new ConcurrentHashMap<>();
        this.recentAlerts = new CopyOnWriteArrayList<>();
        this.maxRecentAlerts = 1000;

        // Build alert rules from the rule engine's rules
        for (Rule rule : ruleEngine.getRules()) {
            if (rule.hasAlertConfig()) {
                Rule.AlertConfig ac = rule.getAlertConfig();
                AlertRule alertRule = new AlertRule(
                        rule.getId(), rule.getName(), rule.getSeverity(),
                        ac.getThreshold(), ac.getWindowSeconds(), ac.getCooldownSeconds(),
                        ac.getMessage()
                );
                alertRules.put(rule.getId(), alertRule);
                log.info("Registered alert rule: {}", alertRule);
            }
        }

        log.info("Alert manager initialized with {} alert rules", alertRules.size());
    }

    /** Constructor for testing with pre-built alert rules. */
    public AlertManager(List<AlertRule> rules, PipelineMetrics metrics) {
        this.metrics = metrics;
        this.alertRules = new HashMap<>();
        this.slidingWindows = new ConcurrentHashMap<>();
        this.lastAlertTimes = new ConcurrentHashMap<>();
        this.recentAlerts = new CopyOnWriteArrayList<>();
        this.maxRecentAlerts = 1000;

        for (AlertRule rule : rules) {
            alertRules.put(rule.getRuleId(), rule);
        }
    }

    /**
     * Evaluate a processed event against all matched alert rules.
     *
     * @param processed the classified and enriched event
     * @return list of alerts triggered by this event (may be empty)
     */
    public List<Alert> evaluate(ProcessedEvent processed) {
        List<Alert> triggered = new ArrayList<>();

        for (String matchedRuleId : processed.getMatchedRuleIds()) {
            AlertRule alertRule = alertRules.get(matchedRuleId);
            if (alertRule == null) {
                continue;
            }

            String source = processed.getEvent().getSource();
            String windowKey = matchedRuleId + ":" + (source != null ? source : "global");
            long now = System.currentTimeMillis();

            // Update the sliding window
            List<Long> timestamps = slidingWindows.computeIfAbsent(windowKey,
                    k -> Collections.synchronizedList(new ArrayList<>()));

            timestamps.add(now);

            // Evict entries outside the window
            long windowStart = now - (alertRule.getWindowSeconds() * 1000L);
            timestamps.removeIf(ts -> ts < windowStart);

            int count = timestamps.size();

            // Check threshold
            if (count >= alertRule.getThreshold()) {
                // Check cooldown dedup
                Long lastFired = lastAlertTimes.get(windowKey);
                long cooldownMs = alertRule.getCooldownSeconds() * 1000L;

                if (lastFired == null || (now - lastFired) >= cooldownMs) {
                    Alert alert = new Alert.Builder()
                            .ruleId(alertRule.getRuleId())
                            .ruleName(alertRule.getRuleName())
                            .severity(alertRule.getSeverity())
                            .message(alertRule.renderMessage(source))
                            .triggerEventId(processed.getEvent().getId())
                            .source(source)
                            .eventCount(count)
                            .windowSeconds(alertRule.getWindowSeconds())
                            .build();

                    triggered.add(alert);
                    lastAlertTimes.put(windowKey, now);

                    // Clear the window after firing to avoid retriggering on next event
                    timestamps.clear();

                    // Store in recent alerts (bounded)
                    recentAlerts.add(alert);
                    while (recentAlerts.size() > maxRecentAlerts) {
                        recentAlerts.remove(0);
                    }

                    metrics.recordAlertFired();
                    log.warn("ALERT FIRED: {} [rule={}, source={}, count={}, window={}s]",
                            alert.getMessage(), alertRule.getRuleId(), source,
                            count, alertRule.getWindowSeconds());
                } else {
                    log.debug("Alert suppressed by cooldown: rule={}, source={}, remaining={}ms",
                            matchedRuleId, source, cooldownMs - (now - lastFired));
                }
            }
        }

        return triggered;
    }

    /**
     * Get recent alerts, optionally filtered by severity.
     */
    public List<Alert> getRecentAlerts(String severity, int limit) {
        List<Alert> result = new ArrayList<>();
        // Iterate in reverse to get most recent first
        for (int i = recentAlerts.size() - 1; i >= 0 && result.size() < limit; i--) {
            Alert alert = recentAlerts.get(i);
            if (severity == null || severity.isEmpty()
                    || severity.equalsIgnoreCase(alert.getSeverity())) {
                result.add(alert);
            }
        }
        return result;
    }

    public int getAlertRuleCount() {
        return alertRules.size();
    }

    public int getTotalAlertsFired() {
        return recentAlerts.size();
    }

    public Map<String, AlertRule> getAlertRules() {
        return Collections.unmodifiableMap(alertRules);
    }
}
