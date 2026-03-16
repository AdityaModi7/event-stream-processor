package com.eventprocessor;

import com.eventprocessor.alerting.Alert;
import com.eventprocessor.alerting.AlertManager;
import com.eventprocessor.alerting.AlertRule;
import com.eventprocessor.metrics.PipelineMetrics;
import com.eventprocessor.model.Event;
import com.eventprocessor.model.ProcessedEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.*;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for the alert manager's sliding window and deduplication logic.
 */
class AlertManagerTest {

    private AlertManager alertManager;
    private PipelineMetrics metrics;

    @BeforeEach
    void setUp() {
        metrics = new PipelineMetrics();

        AlertRule rule = new AlertRule(
                "test-rule", "Test Alert", "HIGH",
                3,    // threshold: 3 events
                60,   // window: 60 seconds
                10,   // cooldown: 10 seconds
                "Alert: {threshold} events in {window}s from {source}"
        );

        alertManager = new AlertManager(Collections.singletonList(rule), metrics);
    }

    @Test
    @DisplayName("Should not fire alert when below threshold")
    void noAlertBelowThreshold() {
        ProcessedEvent pe = createProcessedEvent("host-1", "test-rule");
        List<Alert> alerts = alertManager.evaluate(pe);

        assertThat(alerts).isEmpty();

        pe = createProcessedEvent("host-1", "test-rule");
        alerts = alertManager.evaluate(pe);

        assertThat(alerts).isEmpty();
    }

    @Test
    @DisplayName("Should fire alert when threshold is reached")
    void firesAlertAtThreshold() {
        alertManager.evaluate(createProcessedEvent("host-1", "test-rule"));
        alertManager.evaluate(createProcessedEvent("host-1", "test-rule"));
        List<Alert> alerts = alertManager.evaluate(createProcessedEvent("host-1", "test-rule"));

        assertThat(alerts).hasSize(1);
        assertThat(alerts.get(0).getRuleId()).isEqualTo("test-rule");
        assertThat(alerts.get(0).getSeverity()).isEqualTo("HIGH");
        assertThat(alerts.get(0).getSource()).isEqualTo("host-1");
        assertThat(alerts.get(0).getEventCount()).isEqualTo(3);
    }

    @Test
    @DisplayName("Should deduplicate alerts within cooldown period")
    void deduplicatesWithinCooldown() {
        // Trigger first alert
        alertManager.evaluate(createProcessedEvent("host-1", "test-rule"));
        alertManager.evaluate(createProcessedEvent("host-1", "test-rule"));
        List<Alert> firstAlerts = alertManager.evaluate(createProcessedEvent("host-1", "test-rule"));
        assertThat(firstAlerts).hasSize(1);

        // Try to trigger again immediately -- should be suppressed by cooldown
        alertManager.evaluate(createProcessedEvent("host-1", "test-rule"));
        alertManager.evaluate(createProcessedEvent("host-1", "test-rule"));
        List<Alert> secondAlerts = alertManager.evaluate(createProcessedEvent("host-1", "test-rule"));

        assertThat(secondAlerts).isEmpty();
    }

    @Test
    @DisplayName("Should track alerts per source independently")
    void tracksPerSourceIndependently() {
        // 3 events from host-1
        alertManager.evaluate(createProcessedEvent("host-1", "test-rule"));
        alertManager.evaluate(createProcessedEvent("host-1", "test-rule"));
        List<Alert> host1Alerts = alertManager.evaluate(createProcessedEvent("host-1", "test-rule"));

        // Only 2 events from host-2 -- should not trigger
        alertManager.evaluate(createProcessedEvent("host-2", "test-rule"));
        List<Alert> host2Alerts = alertManager.evaluate(createProcessedEvent("host-2", "test-rule"));

        assertThat(host1Alerts).hasSize(1);
        assertThat(host2Alerts).isEmpty();
    }

    @Test
    @DisplayName("Should not evaluate events for non-existent alert rules")
    void ignoresEventsForNonExistentRules() {
        ProcessedEvent pe = createProcessedEvent("host-1", "nonexistent-rule");
        List<Alert> alerts = alertManager.evaluate(pe);

        assertThat(alerts).isEmpty();
    }

    @Test
    @DisplayName("Should render alert message with template substitution")
    void rendersAlertMessage() {
        alertManager.evaluate(createProcessedEvent("web-server-01", "test-rule"));
        alertManager.evaluate(createProcessedEvent("web-server-01", "test-rule"));
        List<Alert> alerts = alertManager.evaluate(createProcessedEvent("web-server-01", "test-rule"));

        assertThat(alerts).hasSize(1);
        assertThat(alerts.get(0).getMessage())
                .isEqualTo("Alert: 3 events in 60s from web-server-01");
    }

    @Test
    @DisplayName("getRecentAlerts returns fired alerts")
    void recentAlertsTracked() {
        alertManager.evaluate(createProcessedEvent("host-1", "test-rule"));
        alertManager.evaluate(createProcessedEvent("host-1", "test-rule"));
        alertManager.evaluate(createProcessedEvent("host-1", "test-rule"));

        List<Alert> recent = alertManager.getRecentAlerts(null, 10);
        assertThat(recent).hasSize(1);

        List<Alert> filtered = alertManager.getRecentAlerts("LOW", 10);
        assertThat(filtered).isEmpty();
    }

    @Test
    @DisplayName("Should increment metrics on alert fire")
    void incrementsMetrics() {
        alertManager.evaluate(createProcessedEvent("host-1", "test-rule"));
        alertManager.evaluate(createProcessedEvent("host-1", "test-rule"));
        alertManager.evaluate(createProcessedEvent("host-1", "test-rule"));

        assertThat(metrics.getAlertsFired()).isEqualTo(1);
    }

    private static ProcessedEvent createProcessedEvent(String source, String matchedRuleId) {
        Map<String, Object> payload = new HashMap<>();
        payload.put("key", "value");
        Event event = new Event(source, "test_event", payload);
        ProcessedEvent pe = new ProcessedEvent(event);
        pe.addMatchedRule(matchedRuleId);
        return pe;
    }
}
