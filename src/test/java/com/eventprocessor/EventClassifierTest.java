package com.eventprocessor;

import com.eventprocessor.engine.EventClassifier;
import com.eventprocessor.engine.Rule;
import com.eventprocessor.engine.RuleEngine;
import com.eventprocessor.model.Event;
import com.eventprocessor.model.ProcessedEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.*;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for event classification logic.
 */
class EventClassifierTest {

    private EventClassifier classifier;

    @BeforeEach
    void setUp() {
        Rule criticalRule = buildRule("critical-rule", "INFRASTRUCTURE", "CRITICAL",
                Collections.singletonList(new Rule.Condition("type", "equals", "infra_alert")));

        Rule mediumRule = buildRule("medium-rule", "APPLICATION", "MEDIUM",
                Collections.singletonList(new Rule.Condition("type", "equals", "app_warning")));

        // A rule that also matches infra_alert (to test multi-rule matching)
        Rule secondaryRule = buildRule("secondary-rule", "MONITORING", "HIGH",
                Collections.singletonList(new Rule.Condition("type", "equals", "infra_alert")));

        RuleEngine engine = new RuleEngine(Arrays.asList(criticalRule, mediumRule, secondaryRule));
        classifier = new EventClassifier(engine);
    }

    @Test
    @DisplayName("Should classify event matching a single rule")
    void classifiesSingleRuleMatch() {
        Map<String, Object> payload = new HashMap<>();
        payload.put("message", "high latency");
        Event event = new Event("service-a", "app_warning", payload);
        ProcessedEvent result = classifier.classify(event);

        assertThat(result.getCategory()).isEqualTo("APPLICATION");
        assertThat(result.getAssignedSeverity()).isEqualTo("MEDIUM");
        assertThat(result.getMatchedRuleIds()).containsExactly("medium-rule");
    }

    @Test
    @DisplayName("Should assign highest severity when multiple rules match")
    void assignsHighestSeverityForMultipleMatches() {
        Map<String, Object> payload = new HashMap<>();
        payload.put("message", "disk full");
        Event event = new Event("host-01", "infra_alert", payload);
        ProcessedEvent result = classifier.classify(event);

        assertThat(result.getMatchedRuleIds()).containsExactlyInAnyOrder("critical-rule", "secondary-rule");
        assertThat(result.getAssignedSeverity()).isEqualTo("CRITICAL");
        assertThat(result.getCategory()).isEqualTo("INFRASTRUCTURE");
    }

    @Test
    @DisplayName("Should classify unmatched events as unclassified")
    void classifiesUnmatchedAsUnclassified() {
        Map<String, Object> payload = new HashMap<>();
        payload.put("value", 72);
        Event event = new Event("sensor-1", "temperature", payload);
        ProcessedEvent result = classifier.classify(event);

        assertThat(result.getClassification()).isEqualTo("unclassified");
        assertThat(result.getCategory()).isEqualTo("UNKNOWN");
        assertThat(result.getAssignedSeverity()).isEqualTo("INFO");
        assertThat(result.getMatchedRuleIds()).isEmpty();
    }

    @Test
    @DisplayName("Should set processing latency")
    void setsProcessingLatency() {
        Event event = new Event("host-01", "infra_alert", new HashMap<>());
        ProcessedEvent result = classifier.classify(event);

        assertThat(result.getProcessingLatencyMs()).isGreaterThanOrEqualTo(0);
    }

    @Test
    @DisplayName("Should preserve original event in processed event")
    void preservesOriginalEvent() {
        Map<String, Object> payload = new HashMap<>();
        payload.put("key", "value");
        Event event = new Event("host-01", "app_warning", payload);
        ProcessedEvent result = classifier.classify(event);

        assertThat(result.getEvent()).isSameAs(event);
        assertThat(result.getEvent().getSource()).isEqualTo("host-01");
        assertThat(result.getEvent().getType()).isEqualTo("app_warning");
    }

    @Test
    @DisplayName("toIndexableMap produces valid map with all fields")
    void toIndexableMapIncludesAllFields() {
        Map<String, Object> payload = new HashMap<>();
        payload.put("disk", "sda1");
        Event event = new Event("host-01", "infra_alert", payload);
        ProcessedEvent result = classifier.classify(event);
        result.addEnrichment("region", "us-east-1");

        Map<String, Object> map = result.toIndexableMap();

        assertThat(map).containsKeys(
                "event_id", "source", "type", "timestamp", "severity",
                "category", "classification", "matched_rules", "enrichments",
                "processed_at", "processing_latency_ms"
        );
        assertThat(map.get("source")).isEqualTo("host-01");
        assertThat(map.get("severity")).isEqualTo("CRITICAL");
    }

    private static Rule buildRule(String id, String category, String severity,
                                   List<Rule.Condition> conditions) {
        Rule rule = new Rule();
        rule.setId(id);
        rule.setName(id);
        rule.setCategory(category);
        rule.setSeverity(severity);
        rule.setConditions(conditions);
        Map<String, String> enrichments = new HashMap<>();
        enrichments.put("classification", category.toLowerCase());
        rule.setEnrichments(enrichments);
        return rule;
    }
}
