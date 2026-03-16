package com.eventprocessor.storage;

import com.eventprocessor.metrics.PipelineMetrics;
import com.eventprocessor.model.ProcessedEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.http.HttpHost;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.RestHighLevelClient;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.sort.SortOrder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Bulk-indexes processed events into Elasticsearch with retry logic.
 *
 * Events are buffered in an internal queue and flushed either when the batch size
 * threshold is reached or when the flush interval timer fires, whichever comes first.
 * This batching strategy optimizes indexing throughput while keeping latency bounded.
 *
 * Index naming follows the pattern: {prefix}-{yyyy.MM.dd}, enabling time-based
 * index lifecycle management (ILM) and efficient range queries.
 */
public class ElasticsearchWriter {

    private static final Logger log = LoggerFactory.getLogger(ElasticsearchWriter.class);
    private static final DateTimeFormatter INDEX_DATE_FORMAT =
            DateTimeFormatter.ofPattern("yyyy.MM.dd").withZone(ZoneOffset.UTC);

    private final RestHighLevelClient client;
    private final IndexTemplateManager templateManager;
    private final PipelineMetrics metrics;
    private final ObjectMapper objectMapper;
    private final String indexPrefix;
    private final int batchSize;
    private final int maxRetries;
    private final long retryBackoffMs;

    private final BlockingQueue<ProcessedEvent> buffer;
    private final ScheduledExecutorService flushScheduler;
    private final AtomicBoolean running;

    @SuppressWarnings("unchecked")
    public ElasticsearchWriter(Map<String, Object> esConfig, PipelineMetrics metrics) {
        this.metrics = metrics;
        this.running = new AtomicBoolean(false);
        this.objectMapper = new ObjectMapper();
        this.objectMapper.registerModule(new JavaTimeModule());

        // Parse config
        List<String> hosts = esConfig.containsKey("hosts")
                ? (List<String>) esConfig.get("hosts")
                : Arrays.asList("http://localhost:9200");
        this.indexPrefix = esConfig.containsKey("index-prefix")
                ? (String) esConfig.get("index-prefix") : "events";

        Map<String, Object> bulkConfig = esConfig.containsKey("bulk")
                ? (Map<String, Object>) esConfig.get("bulk")
                : Collections.<String, Object>emptyMap();
        this.batchSize = toInt(bulkConfig.getOrDefault("batch-size", 200));
        long flushIntervalMs = toLong(bulkConfig.getOrDefault("flush-interval-ms", 5000));
        this.maxRetries = toInt(bulkConfig.getOrDefault("max-retries", 3));
        this.retryBackoffMs = toLong(bulkConfig.getOrDefault("retry-backoff-ms", 1000));

        // Build ES client
        HttpHost[] httpHosts = new HttpHost[hosts.size()];
        for (int i = 0; i < hosts.size(); i++) {
            httpHosts[i] = HttpHost.create(hosts.get(i));
        }

        this.client = new RestHighLevelClient(
                RestClient.builder(httpHosts)
                        .setRequestConfigCallback(rc -> rc
                                .setConnectTimeout(5000)
                                .setSocketTimeout(60000))
        );

        this.templateManager = new IndexTemplateManager(client, esConfig);

        this.buffer = new LinkedBlockingQueue<>(10000);
        this.flushScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "es-flush-timer");
            t.setDaemon(true);
            return t;
        });

        // Schedule periodic flush
        this.flushScheduler.scheduleAtFixedRate(this::flushBuffer,
                flushIntervalMs, flushIntervalMs, TimeUnit.MILLISECONDS);

        log.info("Elasticsearch writer initialized: hosts={}, prefix={}, batchSize={}, flushInterval={}ms",
                hosts, indexPrefix, batchSize, flushIntervalMs);
    }

    /**
     * Initialize index templates on startup.
     */
    public void start() throws IOException {
        running.set(true);
        templateManager.ensureTemplate();
        log.info("Elasticsearch writer started");
    }

    /**
     * Enqueue a processed event for bulk indexing.
     * Applies backpressure if the buffer is full.
     *
     * @return true if the event was accepted, false if the buffer is full
     */
    public boolean index(ProcessedEvent event) {
        if (!running.get()) {
            return false;
        }
        boolean accepted = buffer.offer(event);
        if (!accepted) {
            log.warn("ES write buffer full, applying backpressure");
            metrics.recordBackpressure();
        }
        if (buffer.size() >= batchSize) {
            flushBuffer();
        }
        return accepted;
    }

    /**
     * Index a batch of events immediately.
     */
    public void indexBatch(List<ProcessedEvent> events) {
        if (events == null || events.isEmpty()) return;
        executeBulk(events);
    }

    /**
     * Drain the internal buffer and execute a bulk request.
     */
    private synchronized void flushBuffer() {
        if (buffer.isEmpty()) return;

        List<ProcessedEvent> batch = new ArrayList<>(Math.min(buffer.size(), batchSize));
        buffer.drainTo(batch, batchSize);

        if (!batch.isEmpty()) {
            executeBulk(batch);
        }
    }

    private void executeBulk(List<ProcessedEvent> batch) {
        int attempt = 0;
        List<ProcessedEvent> toIndex = new ArrayList<>(batch);

        while (attempt <= maxRetries && !toIndex.isEmpty()) {
            try {
                BulkRequest bulkRequest = new BulkRequest();

                for (ProcessedEvent pe : toIndex) {
                    String indexName = resolveIndexName(pe);
                    Map<String, Object> doc = pe.toIndexableMap();
                    String json = objectMapper.writeValueAsString(doc);

                    IndexRequest indexReq = new IndexRequest(indexName)
                            .id(pe.getEvent().getId())
                            .source(json, XContentType.JSON);
                    bulkRequest.add(indexReq);
                }

                BulkResponse response = client.bulk(bulkRequest, RequestOptions.DEFAULT);

                if (response.hasFailures()) {
                    List<ProcessedEvent> failed = new ArrayList<>();
                    BulkItemResponse[] items = response.getItems();
                    for (int i = 0; i < items.length; i++) {
                        if (items[i].isFailed()) {
                            log.warn("Bulk index error for doc {}: {}",
                                    items[i].getId(), items[i].getFailureMessage());
                            if (i < toIndex.size()) {
                                failed.add(toIndex.get(i));
                            }
                        }
                    }
                    int successCount = toIndex.size() - failed.size();
                    metrics.recordIndexed(successCount);
                    log.warn("Bulk request partially failed: {}/{} succeeded", successCount, toIndex.size());
                    toIndex = failed;
                    attempt++;

                    if (attempt <= maxRetries && !toIndex.isEmpty()) {
                        Thread.sleep(retryBackoffMs * attempt);
                    }
                } else {
                    metrics.recordIndexed(toIndex.size());
                    log.debug("Indexed {} events into Elasticsearch", toIndex.size());
                    return;
                }
            } catch (IOException e) {
                attempt++;
                log.error("Bulk indexing failed (attempt {}/{}): {}",
                        attempt, maxRetries + 1, e.getMessage());
                if (attempt <= maxRetries) {
                    try {
                        Thread.sleep(retryBackoffMs * attempt);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }

        if (!toIndex.isEmpty()) {
            log.error("Failed to index {} events after {} retries", toIndex.size(), maxRetries);
        }
    }

    private String resolveIndexName(ProcessedEvent event) {
        Instant ts = event.getEvent().getTimestamp();
        if (ts == null) ts = Instant.now();
        return indexPrefix + "-" + INDEX_DATE_FORMAT.format(ts);
    }

    /**
     * Search events in Elasticsearch using simple query parameters.
     */
    public List<Map<String, Object>> searchEvents(String type, String severity,
                                                    String keyword, String timeFrom,
                                                    String timeTo, int maxResults) {
        try {
            SearchRequest searchRequest = new SearchRequest(indexPrefix + "-*");
            SearchSourceBuilder sourceBuilder = new SearchSourceBuilder();
            sourceBuilder.size(maxResults);

            BoolQueryBuilder boolQuery = QueryBuilders.boolQuery();

            if (type != null && !type.isEmpty()) {
                boolQuery.filter(QueryBuilders.termQuery("type", type));
            }
            if (severity != null && !severity.isEmpty()) {
                boolQuery.filter(QueryBuilders.termQuery("severity", severity));
            }
            if (keyword != null && !keyword.isEmpty()) {
                boolQuery.must(QueryBuilders.queryStringQuery("*" + keyword + "*"));
            }
            if (timeFrom != null || timeTo != null) {
                boolQuery.filter(QueryBuilders.rangeQuery("timestamp")
                        .gte(timeFrom).lte(timeTo));
            }

            sourceBuilder.query(boolQuery);
            sourceBuilder.sort("timestamp", SortOrder.DESC);
            searchRequest.source(sourceBuilder);

            SearchResponse response = client.search(searchRequest, RequestOptions.DEFAULT);
            List<Map<String, Object>> results = new ArrayList<>();
            for (SearchHit hit : response.getHits().getHits()) {
                results.add(hit.getSourceAsMap());
            }

            return results;
        } catch (Exception e) {
            log.error("Event search failed: {}", e.getMessage(), e);
            return Collections.emptyList();
        }
    }

    /**
     * Flush remaining buffer and close the client.
     */
    public void shutdown() {
        log.info("Shutting down Elasticsearch writer...");
        running.set(false);
        flushScheduler.shutdown();
        flushBuffer(); // final flush
        try {
            client.close();
        } catch (IOException e) {
            log.warn("Error closing ES client: {}", e.getMessage());
        }
        log.info("Elasticsearch writer shut down");
    }

    public RestHighLevelClient getClient() {
        return client;
    }

    public int getBufferSize() {
        return buffer.size();
    }

    private static int toInt(Object obj) {
        if (obj instanceof Number) return ((Number) obj).intValue();
        try { return Integer.parseInt(String.valueOf(obj)); } catch (Exception e) { return 1; }
    }

    private static long toLong(Object obj) {
        if (obj instanceof Number) return ((Number) obj).longValue();
        try { return Long.parseLong(String.valueOf(obj)); } catch (Exception e) { return 1; }
    }
}
