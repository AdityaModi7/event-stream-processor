package com.eventprocessor.engine;

import com.eventprocessor.model.Event;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.util.*;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/**
 * Loads processing rules from a YAML configuration file and evaluates events against them.
 *
 * The engine supports multiple condition operators: equals, not_equals, contains,
 * matches (regex), greater_than, and less_than. All conditions within a single rule
 * are evaluated with AND semantics -- every condition must match for the rule to fire.
 *
 * Rules are evaluated in definition order. Multiple rules can match a single event.
 */
public class RuleEngine {

    private static final Logger log = LoggerFactory.getLogger(RuleEngine.class);

    private final List<Rule> rules;
    private final Map<String, Pattern> compiledPatterns;

    public RuleEngine(String rulesFilePath) throws IOException {
        this.compiledPatterns = new HashMap<>();
        this.rules = loadRules(rulesFilePath);
        log.info("Rule engine initialized with {} rules from {}", rules.size(), rulesFilePath);
    }

    /** Constructor for testing -- accepts rules directly. */
    public RuleEngine(List<Rule> rules) {
        this.compiledPatterns = new HashMap<>();
        this.rules = rules;
        precompilePatterns();
        log.info("Rule engine initialized with {} rules (in-memory)", rules.size());
    }

    @SuppressWarnings("unchecked")
    private List<Rule> loadRules(String filePath) throws IOException {
        ObjectMapper yamlMapper = new ObjectMapper(new YAMLFactory());
        Map<String, Object> root = yamlMapper.readValue(new File(filePath), Map.class);

        List<Map<String, Object>> rawRules = (List<Map<String, Object>>) root.get("rules");
        if (rawRules == null) {
            log.warn("No rules found in {}", filePath);
            return Collections.emptyList();
        }

        List<Rule> parsed = new ArrayList<>();
        for (Map<String, Object> raw : rawRules) {
            try {
                Rule rule = parseRule(raw);
                parsed.add(rule);
                log.debug("Loaded rule: {} [{}]", rule.getId(), rule.getSeverity());
            } catch (Exception e) {
                log.error("Failed to parse rule: {}", raw.get("id"), e);
            }
        }

        precompilePatterns();
        return parsed;
    }

    @SuppressWarnings("unchecked")
    private Rule parseRule(Map<String, Object> raw) {
        Rule rule = new Rule();
        rule.setId((String) raw.get("id"));
        rule.setName((String) raw.get("name"));
        rule.setDescription((String) raw.get("description"));
        rule.setCategory((String) raw.get("category"));
        rule.setSeverity((String) raw.get("severity"));

        List<Map<String, String>> rawConditions = (List<Map<String, String>>) raw.get("conditions");
        if (rawConditions != null) {
            List<Rule.Condition> conditions = new ArrayList<>();
            for (Map<String, String> rc : rawConditions) {
                conditions.add(new Rule.Condition(rc.get("field"), rc.get("operator"), rc.get("value")));
            }
            rule.setConditions(conditions);
        }

        Map<String, String> enrichments = (Map<String, String>) raw.get("enrichments");
        if (enrichments != null) {
            rule.setEnrichments(enrichments);
        }

        Map<String, Object> alertRaw = (Map<String, Object>) raw.get("alert");
        if (alertRaw != null) {
            Rule.AlertConfig ac = new Rule.AlertConfig();
            ac.setEnabled(Boolean.TRUE.equals(alertRaw.get("enabled")));
            ac.setThreshold(toInt(alertRaw.get("threshold"), 1));
            ac.setWindowSeconds(toInt(alertRaw.get("window-seconds"), 60));
            ac.setCooldownSeconds(toInt(alertRaw.get("cooldown-seconds"), 300));
            ac.setMessage((String) alertRaw.get("message"));
            rule.setAlertConfig(ac);
        }

        return rule;
    }

    private void precompilePatterns() {
        for (Rule rule : rules) {
            for (Rule.Condition condition : rule.getConditions()) {
                if ("matches".equals(condition.getOperator())) {
                    String key = condition.getValue();
                    if (!compiledPatterns.containsKey(key)) {
                        try {
                            compiledPatterns.put(key, Pattern.compile(key));
                        } catch (PatternSyntaxException e) {
                            log.error("Invalid regex in rule {}: {}", rule.getId(), key, e);
                        }
                    }
                }
            }
        }
    }

    /**
     * Evaluates a single event against all loaded rules.
     *
     * @return list of rules that matched the event (may be empty, never null)
     */
    public List<Rule> evaluate(Event event) {
        List<Rule> matched = new ArrayList<>();
        for (Rule rule : rules) {
            if (allConditionsMatch(rule, event)) {
                matched.add(rule);
            }
        }
        return matched;
    }

    private boolean allConditionsMatch(Rule rule, Event event) {
        for (Rule.Condition condition : rule.getConditions()) {
            if (!evaluateCondition(condition, event)) {
                return false;
            }
        }
        return true;
    }

    private boolean evaluateCondition(Rule.Condition condition, Event event) {
        Object fieldValue = event.getFieldValue(condition.getField());
        String expected = condition.getValue();

        if (fieldValue == null) {
            return false;
        }

        String actual = String.valueOf(fieldValue);

        switch (condition.getOperator()) {
            case "equals":
                return actual.equals(expected);
            case "not_equals":
                return !actual.equals(expected);
            case "contains":
                return actual.contains(expected);
            case "matches":
                Pattern p = compiledPatterns.get(expected);
                return p != null && p.matcher(actual).find();
            case "greater_than":
                return compareNumeric(actual, expected) > 0;
            case "less_than":
                return compareNumeric(actual, expected) < 0;
            default:
                log.warn("Unknown operator: {}", condition.getOperator());
                return false;
        }
    }

    private int compareNumeric(String actual, String expected) {
        try {
            double a = Double.parseDouble(actual);
            double b = Double.parseDouble(expected);
            return Double.compare(a, b);
        } catch (NumberFormatException e) {
            return actual.compareTo(expected);
        }
    }

    private static int toInt(Object obj, int defaultValue) {
        if (obj instanceof Number) {
            return ((Number) obj).intValue();
        }
        if (obj instanceof String) {
            try {
                return Integer.parseInt((String) obj);
            } catch (NumberFormatException e) {
                return defaultValue;
            }
        }
        return defaultValue;
    }

    public List<Rule> getRules() {
        return Collections.unmodifiableList(rules);
    }

    public Optional<Rule> getRuleById(String id) {
        return rules.stream().filter(r -> r.getId().equals(id)).findFirst();
    }

    public int getRuleCount() {
        return rules.size();
    }
}
