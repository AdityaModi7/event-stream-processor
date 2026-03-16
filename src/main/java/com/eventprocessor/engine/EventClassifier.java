package com.eventprocessor.engine;

import com.eventprocessor.model.Event;
import com.eventprocessor.model.ProcessedEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.List;

/**
 * Classifies events by running them through the rule engine and applying
 * matched-rule metadata to a ProcessedEvent wrapper.
 *
 * Classification follows a highest-severity-wins strategy when multiple rules match:
 * CRITICAL > HIGH > MEDIUM > LOW > INFO. Category and classification are taken from
 * the highest-severity matching rule.
 */
public class EventClassifier {

    private static final Logger log = LoggerFactory.getLogger(EventClassifier.class);

    private static final List<String> SEVERITY_ORDER =
            Arrays.asList("INFO", "LOW", "MEDIUM", "HIGH", "CRITICAL");

    private final RuleEngine ruleEngine;

    public EventClassifier(RuleEngine ruleEngine) {
        this.ruleEngine = ruleEngine;
    }

    /**
     * Classify a raw event by evaluating it against all rules.
     *
     * @param event the raw event
     * @return a ProcessedEvent with classification metadata applied
     */
    public ProcessedEvent classify(Event event) {
        long startNanos = System.nanoTime();

        ProcessedEvent processed = new ProcessedEvent(event);
        List<Rule> matchedRules = ruleEngine.evaluate(event);

        if (matchedRules.isEmpty()) {
            processed.setClassification("unclassified");
            processed.setCategory("UNKNOWN");
            if (processed.getAssignedSeverity() == null) {
                processed.setAssignedSeverity("INFO");
            }
        } else {
            Rule highestSeverityRule = selectHighestSeverity(matchedRules);

            for (Rule rule : matchedRules) {
                processed.addMatchedRule(rule.getId());
            }

            processed.setCategory(highestSeverityRule.getCategory());
            processed.setAssignedSeverity(highestSeverityRule.getSeverity());

            // Use the classification from the enrichment map if available
            String classification = highestSeverityRule.getEnrichments().get("classification");
            processed.setClassification(classification != null ? classification : highestSeverityRule.getCategory().toLowerCase());
        }

        long latencyMs = (System.nanoTime() - startNanos) / 1_000_000;
        processed.setProcessingLatencyMs(latencyMs);

        if (log.isTraceEnabled()) {
            log.trace("Classified event {} -> category={}, severity={}, rules={}",
                    event.getId(), processed.getCategory(),
                    processed.getAssignedSeverity(), processed.getMatchedRuleIds());
        }

        return processed;
    }

    private Rule selectHighestSeverity(List<Rule> rules) {
        Rule highest = rules.get(0);
        int highestIdx = severityIndex(highest.getSeverity());

        for (int i = 1; i < rules.size(); i++) {
            int idx = severityIndex(rules.get(i).getSeverity());
            if (idx > highestIdx) {
                highest = rules.get(i);
                highestIdx = idx;
            }
        }
        return highest;
    }

    private int severityIndex(String severity) {
        if (severity == null) return 0;
        int idx = SEVERITY_ORDER.indexOf(severity.toUpperCase());
        return idx >= 0 ? idx : 0;
    }
}
