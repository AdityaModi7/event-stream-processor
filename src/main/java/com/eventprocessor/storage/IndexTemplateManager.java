package com.eventprocessor.storage;

import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.RestHighLevelClient;
import org.elasticsearch.client.indices.ComposableIndexTemplateExistRequest;
import org.elasticsearch.client.indices.PutComposableIndexTemplateRequest;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.Template;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.settings.Settings;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;

/**
 * Manages Elasticsearch index templates for event data.
 *
 * On startup, creates or updates an index template that applies to all event indices
 * matching the configured prefix pattern. The template defines field mappings optimized
 * for event search and aggregation workloads: keyword fields for exact-match filters,
 * text fields for full-text search, date fields for time-range queries, and nested
 * objects for payload data.
 */
public class IndexTemplateManager {

    private static final Logger log = LoggerFactory.getLogger(IndexTemplateManager.class);

    private final RestHighLevelClient client;
    private final String templateName;
    private final String indexPrefix;
    private final int shards;
    private final int replicas;

    @SuppressWarnings("unchecked")
    public IndexTemplateManager(RestHighLevelClient client, Map<String, Object> esConfig) {
        this.client = client;
        Map<String, Object> templateConfig = esConfig.containsKey("template")
                ? (Map<String, Object>) esConfig.get("template")
                : Collections.<String, Object>emptyMap();
        this.templateName = templateConfig.containsKey("name")
                ? (String) templateConfig.get("name") : "events-template";
        this.indexPrefix = esConfig.containsKey("index-prefix")
                ? (String) esConfig.get("index-prefix") : "events";
        this.shards = toInt(templateConfig.getOrDefault("shards", 1));
        this.replicas = toInt(templateConfig.getOrDefault("replicas", 0));
    }

    /**
     * Ensure the index template exists. Creates it if missing, or logs if already present.
     */
    public void ensureTemplate() throws IOException {
        boolean exists = false;
        try {
            exists = client.indices().existsIndexTemplate(
                    new ComposableIndexTemplateExistRequest(templateName),
                    RequestOptions.DEFAULT
            );
        } catch (Exception e) {
            log.debug("Template existence check failed (will attempt create): {}", e.getMessage());
        }

        if (exists) {
            log.info("Index template '{}' already exists", templateName);
            return;
        }

        createTemplate();
    }

    private void createTemplate() throws IOException {
        String indexPattern = indexPrefix + "-*";

        String mappingsJson = "{"
                + "\"dynamic\": true,"
                + "\"properties\": {"
                + "  \"event_id\": {\"type\": \"keyword\"},"
                + "  \"source\": {\"type\": \"keyword\"},"
                + "  \"type\": {\"type\": \"keyword\"},"
                + "  \"timestamp\": {\"type\": \"date\", \"format\": \"strict_date_optional_time||epoch_millis\"},"
                + "  \"original_severity\": {\"type\": \"keyword\"},"
                + "  \"severity\": {\"type\": \"keyword\"},"
                + "  \"classification\": {\"type\": \"keyword\"},"
                + "  \"category\": {\"type\": \"keyword\"},"
                + "  \"matched_rules\": {\"type\": \"keyword\"},"
                + "  \"processed_at\": {\"type\": \"date\", \"format\": \"strict_date_optional_time||epoch_millis\"},"
                + "  \"processing_latency_ms\": {\"type\": \"long\"},"
                + "  \"payload\": {\"type\": \"object\", \"dynamic\": true},"
                + "  \"metadata\": {\"type\": \"object\", \"dynamic\": true},"
                + "  \"enrichments\": {\"type\": \"object\", \"dynamic\": true}"
                + "}"
                + "}";

        Settings settings = Settings.builder()
                .put("index.number_of_shards", shards)
                .put("index.number_of_replicas", replicas)
                .put("index.refresh_interval", "5s")
                .build();

        Template template = new Template(settings, new CompressedXContent(mappingsJson), null);

        ComposableIndexTemplate composable = new ComposableIndexTemplate(
                Arrays.asList(indexPattern),
                template,
                null, 100L, null, null
        );

        PutComposableIndexTemplateRequest request = new PutComposableIndexTemplateRequest()
                .name(templateName)
                .indexTemplate(composable);

        client.indices().putIndexTemplate(request, RequestOptions.DEFAULT);
        log.info("Created index template '{}' for pattern '{}' (shards={}, replicas={})",
                templateName, indexPattern, shards, replicas);
    }

    public String getIndexPrefix() {
        return indexPrefix;
    }

    private static int toInt(Object obj) {
        if (obj instanceof Number) return ((Number) obj).intValue();
        try { return Integer.parseInt(String.valueOf(obj)); } catch (Exception e) { return 1; }
    }
}
