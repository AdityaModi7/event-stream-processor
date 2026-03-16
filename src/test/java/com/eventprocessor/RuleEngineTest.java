package com.eventprocessor;

import com.eventprocessor.engine.Rule;
import com.eventprocessor.engine.RuleEngine;
import com.eventprocessor.model.Event;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.*;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for the rule engine's condition evaluation logic.
 */
class RuleEngineTest {

    private RuleEngine ruleEngine;

    @BeforeEach
    void setUp() {
        Rule cpuRule = buildRule("high-cpu", "INFRASTRUCTURE", "CRITICAL",
                Arrays.asList(
                        new Rule.Condition("type", "equals", "system_metric"),
                        new Rule.Condition("payload.metric_name", "equals", "cpu_usage"),
                        new Rule.Condition("payload.value", "greater_than", "90.0")
                ));

        Rule authRule = buildRule("auth-failure", "SECURITY", "HIGH",
                Arrays.asList(
                        new Rule.Condition("type", "equals", "auth_event"),
                        new Rule.Condition("payload.status", "equals", "FAILURE")
                ));

        Rule errorRule = buildRule("error-spike", "APPLICATION", "MEDIUM",
                Arrays.asList(
                        new Rule.Condition("type", "equals", "app_log"),
                        new Rule.Condition("payload.level", "matches", "^(ERROR|FATAL)$")
                ));

        ruleEngine = new RuleEngine(Arrays.asList(cpuRule, authRule, errorRule));
    }

    @Test
    @DisplayName("Should match CPU rule when all conditions are satisfied")
    void matchesCpuRuleWhenAllConditionsMet() {
        Map<String, Object> payload = new HashMap<>();
        payload.put("metric_name", "cpu_usage");
        payload.put("value", 95.5);
        Event event = new Event("host-01", "system_metric", payload);

        List<Rule> matched = ruleEngine.evaluate(event);

        assertThat(matched).hasSize(1);
        assertThat(matched.get(0).getId()).isEqualTo("high-cpu");
        assertThat(matched.get(0).getSeverity()).isEqualTo("CRITICAL");
    }

    @Test
    @DisplayName("Should not match CPU rule when value is below threshold")
    void doesNotMatchCpuRuleWhenBelowThreshold() {
        Map<String, Object> payload = new HashMap<>();
        payload.put("metric_name", "cpu_usage");
        payload.put("value", 45.0);
        Event event = new Event("host-01", "system_metric", payload);

        List<Rule> matched = ruleEngine.evaluate(event);

        assertThat(matched).isEmpty();
    }

    @Test
    @DisplayName("Should match auth failure rule")
    void matchesAuthFailureRule() {
        Map<String, Object> payload = new HashMap<>();
        payload.put("status", "FAILURE");
        payload.put("user", "admin");
        Event event = new Event("auth-service", "auth_event", payload);

        List<Rule> matched = ruleEngine.evaluate(event);

        assertThat(matched).hasSize(1);
        assertThat(matched.get(0).getId()).isEqualTo("auth-failure");
        assertThat(matched.get(0).getCategory()).isEqualTo("SECURITY");
    }

    @Test
    @DisplayName("Should not match auth rule on successful auth")
    void doesNotMatchAuthRuleOnSuccess() {
        Map<String, Object> payload = new HashMap<>();
        payload.put("status", "SUCCESS");
        payload.put("user", "admin");
        Event event = new Event("auth-service", "auth_event", payload);

        List<Rule> matched = ruleEngine.evaluate(event);

        assertThat(matched).isEmpty();
    }

    @Test
    @DisplayName("Should match error rule using regex operator")
    void matchesErrorRuleWithRegex() {
        Map<String, Object> payload = new HashMap<>();
        payload.put("level", "ERROR");
        payload.put("message", "NullPointerException");
        Event event = new Event("api-gateway", "app_log", payload);

        List<Rule> matched = ruleEngine.evaluate(event);

        assertThat(matched).hasSize(1);
        assertThat(matched.get(0).getId()).isEqualTo("error-spike");
    }

    @Test
    @DisplayName("Should match FATAL level via regex")
    void matchesFatalLevelViaRegex() {
        Map<String, Object> payload = new HashMap<>();
        payload.put("level", "FATAL");
        payload.put("message", "Out of memory");
        Event event = new Event("api-gateway", "app_log", payload);

        List<Rule> matched = ruleEngine.evaluate(event);

        assertThat(matched).hasSize(1);
        assertThat(matched.get(0).getId()).isEqualTo("error-spike");
    }

    @Test
    @DisplayName("Should not match any rule for unrecognized event type")
    void noMatchForUnknownEventType() {
        Map<String, Object> payload = new HashMap<>();
        payload.put("value", 72.1);
        Event event = new Event("sensor-42", "temperature_reading", payload);

        List<Rule> matched = ruleEngine.evaluate(event);

        assertThat(matched).isEmpty();
    }

    @Test
    @DisplayName("Should return empty list for event with null payload fields")
    void handlesNullPayloadFields() {
        Event event = new Event("host-01", "system_metric", new HashMap<>());

        List<Rule> matched = ruleEngine.evaluate(event);

        assertThat(matched).isEmpty();
    }

    @Test
    @DisplayName("Should handle numeric comparison with string-encoded doubles")
    void handlesStringEncodedNumericComparison() {
        Map<String, Object> payload = new HashMap<>();
        payload.put("metric_name", "cpu_usage");
        payload.put("value", "91.3");
        Event event = new Event("host-01", "system_metric", payload);

        List<Rule> matched = ruleEngine.evaluate(event);

        assertThat(matched).hasSize(1);
        assertThat(matched.get(0).getId()).isEqualTo("high-cpu");
    }

    @Test
    @DisplayName("getRuleById returns correct rule")
    void getRuleByIdWorks() {
        assertThat(ruleEngine.getRuleById("auth-failure")).isPresent();
        assertThat(ruleEngine.getRuleById("nonexistent")).isEmpty();
    }

    private static Rule buildRule(String id, String category, String severity,
                                   List<Rule.Condition> conditions) {
        Rule rule = new Rule();
        rule.setId(id);
        rule.setName(id);
        rule.setCategory(category);
        rule.setSeverity(severity);
        rule.setConditions(conditions);
        return rule;
    }
}
