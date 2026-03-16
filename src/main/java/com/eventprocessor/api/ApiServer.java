package com.eventprocessor.api;

import com.eventprocessor.alerting.Alert;
import com.eventprocessor.alerting.AlertManager;
import com.eventprocessor.metrics.PipelineMetrics;
import com.eventprocessor.storage.ElasticsearchWriter;
import io.javalin.Javalin;
import io.javalin.http.Context;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.stream.Collectors;

/**
 * REST API server built on Javalin.
 *
 * Exposes endpoints for event search, alert queries, health checks, and
 * Prometheus-compatible metrics. Designed for integration with operational
 * dashboards and automated monitoring systems.
 *
 * Endpoints:
 *   GET /events/search  - Search indexed events (query params: type, severity, keyword, from, to, limit)
 *   GET /alerts          - List recent alerts (query params: severity, limit)
 *   GET /health          - Pipeline health check (returns status, component health, uptime)
 *   GET /metrics         - Prometheus exposition format metrics
 *   GET /metrics/json    - Metrics as JSON
 */
public class ApiServer {

    private static final Logger log = LoggerFactory.getLogger(ApiServer.class);

    private final Javalin app;
    private final PipelineMetrics metrics;
    private final ElasticsearchWriter esWriter;
    private final AlertManager alertManager;

    public ApiServer(int port, String host, PipelineMetrics metrics,
                     ElasticsearchWriter esWriter, AlertManager alertManager) {
        this.metrics = metrics;
        this.esWriter = esWriter;
        this.alertManager = alertManager;

        this.app = Javalin.create(config -> {
            config.showJavalinBanner = false;
        });

        registerRoutes();

        app.start(host, port);
        log.info("API server started on {}:{}", host, port);
    }

    private void registerRoutes() {
        app.get("/events/search", this::handleEventSearch);
        app.get("/alerts", this::handleAlerts);
        app.get("/health", this::handleHealth);
        app.get("/metrics", this::handleMetricsPrometheus);
        app.get("/metrics/json", this::handleMetricsJson);

        // Global exception handler
        app.exception(Exception.class, (e, ctx) -> {
            log.error("API error: {}", e.getMessage(), e);
            Map<String, Object> error = new LinkedHashMap<>();
            error.put("error", "Internal server error");
            error.put("message", e.getMessage() != null ? e.getMessage() : "Unknown error");
            ctx.status(500).json(error);
        });
    }

    /**
     * GET /events/search?type=&severity=&keyword=&from=&to=&limit=
     *
     * Queries Elasticsearch for events matching the given filters.
     */
    private void handleEventSearch(Context ctx) {
        String type = ctx.queryParam("type");
        String severity = ctx.queryParam("severity");
        String keyword = ctx.queryParam("keyword");
        String from = ctx.queryParam("from");
        String to = ctx.queryParam("to");
        String limitStr = ctx.queryParam("limit");
        int limit = 50;
        if (limitStr != null) {
            try {
                limit = Integer.parseInt(limitStr);
            } catch (NumberFormatException ignored) {
            }
        }
        if (limit > 1000) limit = 1000;

        List<Map<String, Object>> results = esWriter.searchEvents(
                type, severity, keyword, from, to, limit);

        Map<String, Object> response = new LinkedHashMap<>();
        response.put("count", results.size());
        response.put("limit", limit);
        response.put("filters", buildFiltersMap(type, severity, keyword, from, to));
        response.put("results", results);

        ctx.json(response);
    }

    /**
     * GET /alerts?severity=&limit=
     *
     * Returns recent alerts, optionally filtered by severity.
     */
    private void handleAlerts(Context ctx) {
        String severity = ctx.queryParam("severity");
        String limitStr = ctx.queryParam("limit");
        int limit = 100;
        if (limitStr != null) {
            try {
                limit = Integer.parseInt(limitStr);
            } catch (NumberFormatException ignored) {
            }
        }

        List<Alert> alerts = alertManager.getRecentAlerts(severity, limit);
        List<Map<String, Object>> alertMaps = alerts.stream()
                .map(Alert::toMap)
                .collect(Collectors.toList());

        Map<String, Object> response = new LinkedHashMap<>();
        response.put("count", alertMaps.size());
        response.put("total_alerts_fired", alertManager.getTotalAlertsFired());
        response.put("alert_rules_configured", alertManager.getAlertRuleCount());
        response.put("alerts", alertMaps);

        ctx.json(response);
    }

    /**
     * GET /health
     *
     * Returns pipeline health status including component states and key metrics.
     */
    private void handleHealth(Context ctx) {
        Map<String, Object> health = new LinkedHashMap<>();
        health.put("status", "running");
        health.put("uptime_seconds", metrics.getUptimeSeconds());

        // Component health
        Map<String, String> components = new LinkedHashMap<>();
        components.put("kafka_consumer", "healthy");
        components.put("rule_engine", "healthy");
        components.put("elasticsearch_writer", esWriter.getBufferSize() < 9000 ? "healthy" : "backpressured");
        components.put("alert_manager", "healthy");
        components.put("api_server", "healthy");
        health.put("components", components);

        // Key throughput stats
        Map<String, Object> throughput = new LinkedHashMap<>();
        throughput.put("events_consumed", metrics.getEventsConsumed());
        throughput.put("events_processed", metrics.getEventsProcessed());
        throughput.put("events_indexed", metrics.getEventsIndexed());
        throughput.put("alerts_fired", metrics.getAlertsFired());
        throughput.put("es_buffer_size", esWriter.getBufferSize());
        throughput.put("assigned_partitions", metrics.getAssignedPartitions());
        health.put("throughput", throughput);

        // Latency
        Map<String, Object> latency = new LinkedHashMap<>();
        latency.put("last_ms", metrics.getLastProcessingLatencyMs());
        latency.put("avg_ms", metrics.getAverageProcessingLatencyMs());
        latency.put("max_ms", metrics.getMaxProcessingLatencyMs());
        health.put("processing_latency", latency);

        ctx.json(health);
    }

    /**
     * GET /metrics
     *
     * Returns metrics in Prometheus text exposition format.
     */
    private void handleMetricsPrometheus(Context ctx) {
        ctx.contentType("text/plain; version=0.0.4; charset=utf-8");
        ctx.result(metrics.toPrometheusFormat());
    }

    /**
     * GET /metrics/json
     *
     * Returns metrics as a JSON object.
     */
    private void handleMetricsJson(Context ctx) {
        ctx.json(metrics.toMap());
    }

    private Map<String, Object> buildFiltersMap(String type, String severity,
                                                 String keyword, String from, String to) {
        Map<String, Object> filters = new LinkedHashMap<>();
        if (type != null) filters.put("type", type);
        if (severity != null) filters.put("severity", severity);
        if (keyword != null) filters.put("keyword", keyword);
        if (from != null) filters.put("from", from);
        if (to != null) filters.put("to", to);
        return filters;
    }

    public void shutdown() {
        log.info("Shutting down API server...");
        app.stop();
        log.info("API server stopped");
    }
}
