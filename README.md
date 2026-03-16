# Real-Time Event Stream Processor

A high-throughput, configurable event ingestion and processing pipeline built on **Apache Kafka** and **Elasticsearch**. Designed for real-time security event monitoring, infrastructure alerting, and operational intelligence at scale.

---

## Architecture

```
                                    +---------------------------+
                                    |      REST API (Javalin)   |
                                    |  /events/search  /alerts  |
                                    |  /health    /metrics      |
                                    +-------------|-------------+
                                                  |
+--------+     +-----------+     +----------------v--------------+     +---------------+
| Kafka  |---->|  Event    |---->|         Rule Engine            |---->| Elasticsearch |
| Topics |     | Consumer  |     |  classify -> enrich -> alert   |     |   (Indexing)  |
+--------+     +-----------+     +---------|---------------------+     +---------------+
                    |                      |
                    |                      v
                    |            +-------------------+
                    |            |   Alert Manager   |
                    |            | sliding windows   |
                    |            | dedup + cooldown   |
                    |            +-------------------+
                    |
                    v
            +--------------+
            | Offset       |
            | Tracker      |
            | (at-least-   |
            |  once)       |
            +--------------+
```

### Data Flow

```
  Kafka Topic           Consumer              Pipeline              Storage
  +---------+      +-------------+      +-----------------+     +-----------+
  | raw     | ---> | deserialize | ---> | classify        | --> | bulk      |
  | events  |      | + validate  |      | enrich          |     | index     |
  | (JSON)  |      | + metadata  |      | alert evaluate  |     | (ES)     |
  +---------+      +-------------+      +-----------------+     +-----------+
                         |                     |
                    offset commit          alert fire
                    (at-least-once)        (with dedup)
```

---

## Key Design Decisions

### At-Least-Once Delivery
Kafka auto-commit is disabled. The `OffsetTracker` commits offsets only after events are fully processed and handed to the ES bulk writer. On consumer rebalance, pending offsets are committed synchronously before partition revocation completes.

### YAML-Driven Rule Engine
Processing rules are defined in `config/rules.yaml`, not in code. Each rule specifies field-level conditions (equals, regex, numeric comparison), a severity/category classification, enrichment fields, and optional alert thresholds. New rules can be added without recompilation.

### Sliding Window Alerting with Dedup
The `AlertManager` uses per-source sliding windows keyed by `rule_id:source`. Events outside the window are evicted on each evaluation. When the count exceeds the threshold, an alert fires -- but only if the cooldown period has elapsed since the last alert for that key. This prevents alert storms during sustained incidents.

### Elasticsearch Bulk Writes
Events are buffered and flushed either at batch-size capacity or on a timer (whichever comes first). Failed documents are retried with exponential backoff. Index names follow `{prefix}-{yyyy.MM.dd}` for natural time-based partitioning and ILM compatibility.

### Backpressure Handling
The ES write buffer is bounded. When full, new events are dropped and a backpressure metric is incremented. The `/health` endpoint reports the writer as "backpressured" when the buffer nears capacity, enabling external load-shedding automation.

### Graceful Shutdown
A JVM shutdown hook orchestrates teardown: Kafka consumer stops first (no new work), then the ES writer flushes remaining buffers, and finally the API server closes. This minimizes data loss during deployments.

---

## Project Structure

```
event-stream-processor/
├── build.gradle                          # Gradle build with all dependencies
├── settings.gradle
├── Dockerfile                            # Multi-stage build (Gradle -> JRE Alpine)
├── docker-compose.yml                    # Zookeeper + Kafka + Elasticsearch + App
├── config/
│   ├── application.yaml                  # Kafka, ES, API, pipeline configuration
│   └── rules.yaml                        # Event processing rules (4 example rules)
├── src/main/java/com/eventprocessor/
│   ├── EventProcessorApplication.java    # Main entry, lifecycle orchestration
│   ├── kafka/
│   │   ├── EventConsumer.java            # Partition-aware consumer with rebalance handling
│   │   ├── EventDeserializer.java        # JSON deserialization with validation
│   │   └── OffsetTracker.java            # Manual offset commit for at-least-once
│   ├── engine/
│   │   ├── RuleEngine.java               # YAML rule loading, condition evaluation
│   │   ├── Rule.java                     # Rule model (conditions, actions, alert config)
│   │   ├── EventClassifier.java          # Highest-severity-wins classification
│   │   └── EventEnricher.java            # Computed fields, geo-region, timestamps
│   ├── storage/
│   │   ├── ElasticsearchWriter.java      # Bulk indexing with retry and backpressure
│   │   └── IndexTemplateManager.java     # Dynamic ES index template management
│   ├── alerting/
│   │   ├── AlertManager.java             # Sliding window counters + dedup
│   │   ├── AlertRule.java                # Alert configuration model
│   │   └── Alert.java                    # Triggered alert model
│   ├── api/
│   │   └── ApiServer.java               # REST endpoints (Javalin)
│   ├── model/
│   │   ├── Event.java                    # Raw event with dot-notation field access
│   │   └── ProcessedEvent.java           # Classified + enriched event wrapper
│   └── metrics/
│       └── PipelineMetrics.java          # Atomic counters, Prometheus format
├── src/main/resources/
│   └── logback.xml                       # Structured logging configuration
└── src/test/java/com/eventprocessor/
    ├── RuleEngineTest.java               # Condition evaluation (9 test cases)
    ├── AlertManagerTest.java             # Sliding window + dedup (8 test cases)
    └── EventClassifierTest.java          # Classification logic (6 test cases)
```

---

## Getting Started

### Prerequisites

- Java 8+
- Docker and Docker Compose (for infrastructure)
- Gradle 8+ (or use the wrapper)

### Run with Docker Compose

```bash
# Start everything: Zookeeper, Kafka, Elasticsearch, and the app
docker-compose up --build

# The API will be available at http://localhost:8080
```

### Run Locally (with external Kafka/ES)

```bash
# Build
gradle build

# Run tests
gradle test

# Start the application (expects Kafka at localhost:9092, ES at localhost:9200)
gradle run
```

### API Endpoints

**Search Events**
```bash
# Search by type
curl "http://localhost:8080/events/search?type=auth_event&limit=10"

# Search by severity and time range
curl "http://localhost:8080/events/search?severity=CRITICAL&from=2024-01-01T00:00:00Z&to=2024-12-31T23:59:59Z"

# Full-text keyword search
curl "http://localhost:8080/events/search?keyword=NullPointer&limit=50"
```

**Query Alerts**
```bash
# Get recent alerts
curl "http://localhost:8080/alerts"

# Filter by severity
curl "http://localhost:8080/alerts?severity=CRITICAL&limit=20"
```

**Health Check**
```bash
curl "http://localhost:8080/health"
```

**Metrics (Prometheus format)**
```bash
curl "http://localhost:8080/metrics"
```

**Metrics (JSON)**
```bash
curl "http://localhost:8080/metrics/json"
```

### Produce Test Events

```bash
# Using kafka-console-producer (with Docker)
docker exec -it esp-kafka kafka-console-producer \
  --broker-list localhost:9092 \
  --topic raw-events

# Then paste JSON events:
{"source":"host-01","type":"system_metric","payload":{"metric_name":"cpu_usage","value":95.5}}
{"source":"auth-svc","type":"auth_event","payload":{"status":"FAILURE","user":"admin","ip":"10.0.1.55"}}
{"source":"api-gw","type":"app_log","payload":{"level":"ERROR","message":"Connection refused"}}
{"source":"fw-01","type":"network_event","payload":{"direction":"outbound","bytes_transferred":209715200,"dest":"198.51.100.1"}}
```

---

## Configuration

### application.yaml

| Section | Key | Description |
|---------|-----|-------------|
| `kafka.bootstrap-servers` | Kafka broker addresses | `localhost:9092` |
| `kafka.consumer.group-id` | Consumer group ID | `event-processor-group` |
| `kafka.consumer.topics` | Topics to consume | `["raw-events"]` |
| `elasticsearch.hosts` | ES node URLs | `["http://localhost:9200"]` |
| `elasticsearch.bulk.batch-size` | Bulk request batch size | `200` |
| `elasticsearch.bulk.flush-interval-ms` | Max time between flushes | `5000` |
| `api.port` | REST API port | `8080` |

Environment variable overrides: `KAFKA_BOOTSTRAP_SERVERS`, `ELASTICSEARCH_HOSTS`.

### rules.yaml

Each rule defines:
- **conditions**: Field-level predicates (AND logic). Operators: `equals`, `not_equals`, `contains`, `matches` (regex), `greater_than`, `less_than`
- **severity**: CRITICAL, HIGH, MEDIUM, LOW, INFO
- **category**: Organizational tag (SECURITY, INFRASTRUCTURE, NETWORK, APPLICATION)
- **enrichments**: Static key-value pairs added to matched events
- **alert**: Optional threshold-based alerting with sliding window and cooldown dedup

---

## Monitoring

The `/metrics` endpoint exposes Prometheus-compatible metrics:

```
esp_events_consumed_total      - Total events consumed from Kafka
esp_events_processed_total     - Total events processed by rule engine
esp_events_indexed_total       - Total events indexed into Elasticsearch
esp_alerts_fired_total         - Total alerts fired
esp_processing_latency_avg_ms  - Average processing latency
esp_processing_latency_max_ms  - Maximum processing latency
esp_assigned_partitions        - Number of assigned Kafka partitions
esp_backpressure_events_total  - Buffer overflow events (backpressure indicator)
esp_uptime_seconds             - Pipeline uptime
```

---

## Testing

```bash
gradle test
```

Tests cover:
- **RuleEngineTest**: Condition operators (equals, regex, numeric comparison), edge cases (null fields, string-encoded numbers)
- **AlertManagerTest**: Sliding window threshold, cooldown deduplication, per-source isolation, template rendering
- **EventClassifierTest**: Single/multi-rule matching, highest-severity-wins, unclassified events, indexable map generation

---

## Technologies

| Component | Technology | Version |
|-----------|-----------|---------|
| Event Ingestion | Apache Kafka | 3.6.x |
| Search/Analytics | Elasticsearch | 7.17.x |
| REST API | Javalin | 4.6.x |
| Serialization | Jackson | 2.16.x |
| Configuration | SnakeYAML | 2.2 |
| Build | Gradle | 8.5 |
| Runtime | Java | 8+ |
| Container | Docker (multi-stage) | Alpine JRE |
