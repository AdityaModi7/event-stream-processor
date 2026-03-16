package com.eventprocessor.engine;

import com.eventprocessor.model.ProcessedEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.Map;

/**
 * Enriches processed events with computed fields.
 *
 * Enrichments include:
 *  - Rule-defined static enrichments (from rules.yaml enrichments map)
 *  - Timestamp normalization to UTC ISO-8601
 *  - Pipeline processing metadata (ingestion timestamp, pipeline version)
 *  - Source-based geo-region lookup (simplified mapping for demonstration)
 */
public class EventEnricher {

    private static final Logger log = LoggerFactory.getLogger(EventEnricher.class);
    private static final DateTimeFormatter UTC_FORMATTER =
            DateTimeFormatter.ISO_INSTANT.withZone(ZoneOffset.UTC);
    private static final String PIPELINE_VERSION = "1.0.0";

    private final RuleEngine ruleEngine;

    /** Simplified region lookup table -- in production, this would be backed by a geo-IP service. */
    private static final Map<String, String> SOURCE_REGION_MAP;
    static {
        SOURCE_REGION_MAP = new HashMap<>();
        SOURCE_REGION_MAP.put("us-east-1", "US_EAST");
        SOURCE_REGION_MAP.put("us-west-2", "US_WEST");
        SOURCE_REGION_MAP.put("eu-west-1", "EU_WEST");
        SOURCE_REGION_MAP.put("ap-southeast-1", "AP_SOUTHEAST");
    }

    public EventEnricher(RuleEngine ruleEngine) {
        this.ruleEngine = ruleEngine;
    }

    /**
     * Apply all enrichments to a classified ProcessedEvent.
     */
    public void enrich(ProcessedEvent processed) {
        applyRuleEnrichments(processed);
        applyTimestampNormalization(processed);
        applyPipelineMetadata(processed);
        applyGeoRegion(processed);
    }

    private void applyRuleEnrichments(ProcessedEvent processed) {
        for (String ruleId : processed.getMatchedRuleIds()) {
            ruleEngine.getRuleById(ruleId).ifPresent(rule -> {
                for (Map.Entry<String, String> entry : rule.getEnrichments().entrySet()) {
                    processed.addEnrichment(entry.getKey(), entry.getValue());
                }
            });
        }
    }

    private void applyTimestampNormalization(ProcessedEvent processed) {
        Instant ts = processed.getEvent().getTimestamp();
        if (ts != null) {
            processed.addEnrichment("normalized_timestamp", UTC_FORMATTER.format(ts));
        }
    }

    private void applyPipelineMetadata(ProcessedEvent processed) {
        processed.addEnrichment("pipeline_version", PIPELINE_VERSION);
        processed.addEnrichment("ingestion_time", Instant.now().toString());
    }

    private void applyGeoRegion(ProcessedEvent processed) {
        String source = processed.getEvent().getSource();
        if (source != null) {
            // Check if source contains a known region identifier
            for (Map.Entry<String, String> entry : SOURCE_REGION_MAP.entrySet()) {
                if (source.contains(entry.getKey())) {
                    processed.addEnrichment("geo_region", entry.getValue());
                    return;
                }
            }
            processed.addEnrichment("geo_region", "UNKNOWN");
        }
    }
}
