# Phase 2 — Search Service Kafka Consumer & Elasticsearch Indexer (`p2-search-consumer`)

> **Status:** Completed — all unit and Testcontainers integration tests pass (`./mvnw -pl search-service -am verify` and `./mvnw clean verify`).  
> **Depends On:** [p2-search-design.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p2-search-design.md) (Approved).  
> **Scope:** `search-service` Kafka consumer, Elasticsearch `8.17.4` index/alias bootstrap, external-versioned indexing, retry/outage/DLT error handling, observability, and Testcontainers integration tests. No search REST query endpoints yet (next prompt) and no direct product mutation endpoints.

---

## Why This Architecture

`search-service` must maintain an eventually consistent, self-healing read projection of `catalog-service` products in Elasticsearch without ever reading `catalog_db` directly. Because Kafka + the transactional outbox guarantee **at-least-once** delivery (not exactly-once), the consumer must be designed around three invariants:

1. **Idempotent, Monotonic Writes:** Every event carries a complete `ProductSnapshot` and `aggregateVersion`. Using the product UUID as `_id` and strict `version_type=external` with the approved `esVersion = aggregateVersion + 1` convention lets Elasticsearch reject duplicate and out-of-order deliveries (`409 Conflict`) atomically at the shard level.
2. **No Silent Data Loss or DLT Pollution:** Offsets are committed **only** after a confirmed Elasticsearch write, confirmed `409` version conflict, or confirmed DLT broker ack. Poison messages fail fast to `catalog.product.v1.dlt` (0 retries), while transient Elasticsearch errors retry 3 times with exponential backoff, and **prolonged infrastructure outages** pause consumption without committing offsets or polluting the DLT—resuming automatically once Elasticsearch recovers.
3. **Permanent Tombstone-Free Deactivation:** `ProductDeactivated` is indexed as an `INACTIVE` document at `aggregateVersion + 1`, avoiding Elasticsearch's 60-second `index.gc_deletes` tombstone expiry so stale replays can never resurrect deactivated products.

---

## 1. Component Architecture

```mermaid
flowchart LR
    Kafka["Kafka (catalog.product.v1)"]
    Listener["ProductEventKafkaListener (MANUAL / RECORD ack)"]
    Processor["ProductEventProcessor (validate + map)"]
    Writer["ProductIndexWriter (co.elastic.clients)"]
    ES["Elasticsearch 8.17.4 (products_v1 behind alias products)"]
    ErrHandler["SearchKafkaErrorHandler (3 retries + backoff)"]
    DLT["Kafka DLT (catalog.product.v1.dlt)"]
    Recovery["ConsumerOutageRecoveryManager (pause + ES health resume)"]

    Kafka --> Listener
    Listener --> Processor
    Processor --> Writer
    Writer -->|"200/201 or 409 Conflict -> commit offset"| ES
    Processor -->|"NonRetryableEventException (0 retries)"| ErrHandler
    Writer -->|"TransientIndexingException (3 retries)"| ErrHandler
    ErrHandler -->|"Poison pill -> broker ack -> commit offset"| DLT
    ErrHandler -->|"Retries exhausted (prolonged ES outage) -> NO commit"| Recovery
    Recovery -->|"ES healthy -> resume container"| Listener
```

---

## 2. Detailed Implementation Plan

### 2.1 Dependencies (`search-service/pom.xml`)

Add the following dependencies (all versions managed by the parent Spring Boot `3.5.16` BOM):

- **Main:**
  - `org.springframework.kafka:spring-kafka`
  - `co.elastic.clients:elasticsearch-java` (official Elasticsearch Java client)
  - `org.elasticsearch.client:elasticsearch-rest-client` (low-level HTTP transport for `RestClientTransport`)
- **Test:**
  - `org.springframework.boot:spring-boot-testcontainers`
  - `org.testcontainers:junit-jupiter`
  - `org.testcontainers:kafka`
  - `org.testcontainers:elasticsearch`
- **Surefire defaults (`search-service/pom.xml`):**
  - Mirror `catalog-service/pom.xml` by setting `flashcart.search.bootstrap.enabled=false`, `spring.kafka.listener.auto-startup=false`, and `spring.kafka.admin.auto-create=false` as defaults so `SearchServiceApplicationTests` loads cleanly without live Docker containers, while integration tests explicitly enable them against Testcontainers.

### 2.2 Configuration & Properties

- `SearchProperties` (`@ConfigurationProperties(prefix = "flashcart.search")`, Java `record`s):
  - `elasticsearch`: `uris` (`http://127.0.0.1:9200`), `connectTimeoutMs` (`5000`), `socketTimeoutMs` (`10000`)
  - `index`: `alias` (`products`), `primaryIndex` (`products_v1`), `writeIndices` (default `["products_v1"]`), `numberOfShards` (`1`), `numberOfReplicas` (`0`), `refreshInterval` (`1s`)
  - `bootstrap`: `enabled` (`true`)
  - `kafka`: `topic` (`catalog.product.v1`), `dltTopic` (`catalog.product.v1.dlt`), `dltPartitions` (`3`), `dltReplicas` (`1`), `dltSendTimeoutMs` (`5000`), `retry` (`maxRetries=3`, `initialIntervalMs=500`, `multiplier=2.0`, `maxIntervalMs=5000`), `recovery` (`probeIntervalMs=5000`)
- `application.yml`:
  - Configure `spring.kafka.bootstrap-servers` (`${KAFKA_BOOTSTRAP_SERVERS:127.0.0.1:9094}`), consumer `group-id: search-service-indexer-v1`, `auto-offset-reset: earliest`, `enable-auto-commit: false`, `StringDeserializer` for key and value, and producer `StringSerializer` + `acks=all` for DLT publishing.
  - Keep `management.endpoints.web.exposure.include: health,prometheus`.

### 2.3 Elasticsearch Client & Startup Index/Alias Bootstrap

- **`ElasticsearchClientConfig`:**
  - Configures `RestClient` (with connect/socket timeouts), `JacksonJsonpMapper` backed by a Spring-configured `ObjectMapper` (`JavaTimeModule`, `WRITE_DATES_AS_TIMESTAMPS = false` so `Instant` serializes as ISO-8601 UTC), `RestClientTransport`, and `ElasticsearchClient` bean (with proper `@Bean(destroyMethod = "close")` cleanup).
- **`ElasticsearchIndexBootstrapper`** (implements `SmartLifecycle` at phase `0`, executing **before** Spring Kafka's `KafkaListenerEndpointRegistry` at phase `Integer.MAX_VALUE - 100`):
  - **Idempotent index creation:** Checks `indices().exists(primaryIndex)`. If missing, creates `products_v1` with the exact settings (`number_of_shards`, `number_of_replicas`, `refresh_interval`, `sku_normalizer`, `product_text_analyzer`) and `dynamic: strict` mappings from [p2-search-design.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p2-search-design.md). Safely ignores `resource_already_exists_exception` in case multiple instances start concurrently.
  - **Idempotent alias creation:** Checks `indices().existsAlias(alias)`. If missing, binds `products -> products_v1`. Never mutates an existing alias (so a live alias already pointing to `products_v2` is preserved across restarts).
- **`ElasticsearchHealthIndicator`** (implements `HealthIndicator`):
  - Queries Elasticsearch cluster health and exposes `UP`/`DOWN` with cluster name, status, and node count at `/actuator/health`.

### 2.4 Document Model, External-Versioned Writer & Event Processor

- **`ProductDocument`** (Java `record` in `com.flashcart.search.index`):
  - 11 fields matching `ProductSnapshot`: `UUID id`, `String sku`, `String name`, `String description`, `long priceCents`, `String currency`, `UUID categoryId`, `String status`, `long version`, `Instant createdAt`, `Instant updatedAt`.
- **`ProductIndexWriter`** (interface + `ElasticsearchProductIndexWriter` implementation):
  - Writes `ProductDocument` to **all** configured `writeIndices` using `ElasticsearchClient.index(...)` with:
    - `id(document.id().toString())`
    - `version(esVersion)` where `esVersion = aggregateVersion + 1`
    - `versionType(VersionType.External)`
  - Outcome classification:
    - ES `200 OK` / `201 Created` -> `WriteOutcome.INDEXED`
    - ES `409 Conflict` (`version_conflict_engine_exception`) -> `WriteOutcome.STALE_OR_DUPLICATE` (benign)
    - ES `400 Bad Request` (`strict_dynamic_mapping_exception`, `mapper_parsing_exception`, `illegal_argument_exception`) -> throws `NonRetryableEventException`
    - `IOException` or ES `429`/`500`/`502`/`503`/`504` -> throws `TransientIndexingException`
  - Keeping `ProductIndexWriter` as a clean interface also makes transient/prolonged outage simulation in tests clean and deterministic without mocking Elasticsearch internals.
- **`ProductEventProcessor`**:
  - Deserializes `EventEnvelope<ProductEventPayload>` from the Kafka record value.
  - Validates envelope & payload strictly:
    - Non-blank JSON, valid `EventEnvelope<ProductEventPayload>`
    - `eventType` in `{ProductCreated, ProductUpdated, ProductDeactivated}`
    - `schemaVersion == CatalogEventContract.SCHEMA_VERSION_V1` (`1`)
    - Non-null `aggregateId` and `product`, `aggregateId.equals(product.id())`
    - `aggregateVersion >= 0 && aggregateVersion < Long.MAX_VALUE`
    - Non-blank `sku`, `name`, `currency`, `status`, non-null `description`, `categoryId`, `createdAt`, `updatedAt`
    - For `ProductDeactivated`, projects `status = "INACTIVE"` (rejects contradictory payload if `product.status` is not `INACTIVE`).
  - Computes `esVersion = payload.aggregateVersion() + 1` (approved design convention).
  - Delegates to `ProductIndexWriter` and records Micrometer metrics (`SearchIndexerMetrics`).

### 2.5 Kafka Consumer, Offset-Commit Invariant, Retries, Prolonged Outage Recovery & DLT

- **`SearchKafkaConfig`**:
  - Auto-creates `catalog.product.v1.dlt` (`NewTopic`, configurable via `spring.kafka.admin.auto-create`).
  - Configures `ConcurrentKafkaListenerContainerFactory<String, String>` with:
    - `AckMode.RECORD` (`enable-auto-commit: false`) so offsets are committed per record **only** after the listener returns normally or `DefaultErrorHandler` confirms recovery.
    - `DefaultErrorHandler` with `ExponentialBackOffWithMaxRetries(3)` (3 retries with configurable backoff) and `commitRecovered = true`:
      - `addNotRetryableExceptions(NonRetryableEventException.class)` -> **0 retries** for poison messages.
      - **Custom `ConsumerRecordRecoverer`**:
        1. If the failure is `NonRetryableEventException` (poison pill): publishes **synchronously** (`kafkaTemplate.send(dltRecord).get(dltSendTimeoutMs, MILLISECONDS)`) to `catalog.product.v1.dlt` preserving original headers + `dlt-exception-class`, `dlt-exception-message`, `dlt-original-topic`, `dlt-original-partition`, `dlt-original-offset`. Records `outcome=dlt` metric. If DLT publishing fails, rethrows so the offset is **not** committed.
        2. If the failure is `TransientIndexingException` (3 retries exhausted -> **prolonged infrastructure failure**): does **not** publish to DLT and does **not** commit the offset. Increments `search.indexer.infrastructure.pauses`, calls `ConsumerOutageRecoveryManager.pauseForOutage(listenerId)` to pause the Kafka listener container, and rethrows so `DefaultErrorHandler` seeks the partition back to the uncommitted offset.
- **`ConsumerOutageRecoveryManager`**:
  - Tracks paused listener IDs on prolonged Elasticsearch outages.
  - Runs a lightweight scheduled health probe (`@Scheduled(fixedDelayString = "${flashcart.search.kafka.recovery.probe-interval-ms:5000}")`) that checks Elasticsearch reachability (`elasticsearchClient.ping()`). Once Elasticsearch responds healthy, it resumes the paused Kafka listener container(s), which immediately re-fetch and process from the exact uncommitted offset.
- **`ProductEventKafkaListener`**:
  - `@KafkaListener(id = LISTENER_ID, topics = "${flashcart.search.kafka.topic:catalog.product.v1}", groupId = "${spring.kafka.consumer.group-id:search-service-indexer-v1}")`
  - Delegates directly to `ProductEventProcessor.process(record)`.

### 2.6 Observability (`SearchIndexerMetrics`)

- `search.indexer.events.processed` (Counter, tags: `eventType`, `outcome` = `indexed` | `conflict` | `dlt`)
- `search.indexer.es.duration` (Timer for Elasticsearch write latency)
- `search.indexer.event.lag` (Timer recording `Duration.between(occurredAt, now)` clamped at `>= 0`)
- `search.indexer.infrastructure.pauses` (Counter for prolonged ES outage pauses)

---

## 3. File List

### Modified Files
1. `search-service/pom.xml` — add Spring Kafka, official Elasticsearch Java client, Testcontainers (Kafka + Elasticsearch), and surefire defaults.
2. `search-service/src/main/resources/application.yml` — add Kafka consumer/producer, Elasticsearch client, index/alias, retry, and recovery configuration.

### New Main Source Files (`search-service/src/main/java/com/flashcart/search/...`)
3. `config/SearchProperties.java` — strongly typed `@ConfigurationProperties` record hierarchy.
4. `config/ElasticsearchClientConfig.java` — `RestClient`, `JacksonJsonpMapper`, `RestClientTransport`, `ElasticsearchClient`.
5. `config/SearchKafkaConfig.java` — Kafka listener container factory (`AckMode.RECORD`), `DefaultErrorHandler` (3 retries + backoff), DLT topic & synchronous DLT recoverer, prolonged-outage pause hook, `@EnableScheduling`.
6. `index/ProductDocument.java` — 11-field Java `record` matching `ProductSnapshot`.
7. `index/WriteOutcome.java` — enum (`INDEXED`, `STALE_OR_DUPLICATE`).
8. `index/ProductIndexWriter.java` — clean interface for external-versioned indexing.
9. `index/ElasticsearchProductIndexWriter.java` — official ES Java client implementation (`version_type=external`, `409` conflict handling, `400` vs transient error mapping).
10. `index/ElasticsearchIndexBootstrapper.java` — `SmartLifecycle` startup bootstrap creating `products_v1` (strict mappings + custom analyzer/normalizer) and alias `products` idempotently before Kafka consumption starts.
11. `index/ElasticsearchHealthIndicator.java` — Spring Boot Actuator health indicator for Elasticsearch.
12. `consumer/NonRetryableEventException.java` — poison-pill / schema-violation exception (0 retries -> DLT).
13. `consumer/TransientIndexingException.java` — transient ES infrastructure exception (3 retries -> prolonged-outage pause).
14. `consumer/ProductEventProcessor.java` — JSON deserialization, strict validation, `aggregateVersion + 1` convention, `ProductDeactivated` inactive-document projection, metrics.
15. `consumer/ProductEventKafkaListener.java` — `@KafkaListener` entry point.
16. `consumer/ConsumerOutageRecoveryManager.java` — pauses listener on prolonged ES outage and resumes automatically when ES ping succeeds.
17. `metrics/SearchIndexerMetrics.java` — Micrometer counters and timers.

### New Test Files (`search-service/src/test/java/com/flashcart/search/...`)
18. `consumer/ProductEventProcessorTest.java` — unit tests for validation rules, `aggregateVersion + 1` offset, negative/overflow version rejection, `ProductDeactivated` projection, and conflict/indexed metric recording.
19. `SearchIndexerIntegrationTest.java` — Testcontainers (`apache/kafka:3.9.2` + `docker.elastic.co/elasticsearch/elasticsearch:8.17.4`, `arm64`-compatible) covering:
    - Startup index (`products_v1`, `dynamic: strict`) and alias (`products`) bootstrap + idempotent re-run
    - Verification of `aggregateVersion + 1` convention and ES `8.17.4` runtime behavior for `version = 0` with `version_type = external`
    - Product creation (`v0 -> esVersion=1`) and updates (`v1 -> esVersion=2`)
    - Duplicate event idempotency (`409` swallowed, metric incremented, offset committed)
    - Out-of-order stale event rejection (`v2` preserved when stale `v1`/`v0` arrives later)
    - `ProductDeactivated` inactive-document projection (`status=INACTIVE`) and resurrection prevention against stale `ProductCreated`/`ProductUpdated`
    - Seeded dataset parity (batch of `ProductCreated` `v0` + deactivated subset matching exact total, `ACTIVE`, and `INACTIVE` counts)
    - Poison-message DLT routing (`catalog.product.v1.dlt`) without blocking subsequent valid events on the same partition
    - `/actuator/health` (including `elasticsearch: UP`) and `/actuator/prometheus` (`search_indexer_*` metrics)
20. `SearchOutageRecoveryIntegrationTest.java` — Testcontainers integration test covering:
    - **Transient failure recovery:** 2 transient ES failures followed by success on retry #3 (verifying 3-retry backoff recovers and indexes with zero DLT messages)
    - **Prolonged infrastructure failure recovery:** >3 consecutive transient ES failures pause the listener without committing the offset or sending to DLT; once ES becomes healthy again, recovery resumes the listener and indexes the exact uncommitted event cleanly

---

## 4. Acceptance & Verification Plan

After implementation:
1. Run `./mvnw clean verify` — all modules (`common`, `catalog-service`, `search-service`, etc.) compile cleanly and all unit + Testcontainers integration tests pass.
2. Provide two copy-pasteable verification commands to compare PostgreSQL (`catalog_db`) and Elasticsearch (`products` alias) counts—total, `ACTIVE`, and `INACTIVE`—after consuming seeded events on the local Docker Compose stack.
3. Explicitly document backfill limitations (fresh/reset consumer group requirement for `auto-offset-reset: earliest`, Kafka retention expiry, pre-outbox rows, and the deferred keyset REST backfill).
