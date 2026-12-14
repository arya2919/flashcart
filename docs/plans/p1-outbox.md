# Phase 1 — Transactional Outbox & Reliable Event Publishing (`p1-outbox`)

## Why This Architecture

Publishing directly to Kafka inside `ProductService` creates the classic **dual-write problem**: if PostgreSQL commits and Kafka fails (or Kafka publishes and PostgreSQL rolls back), `catalog-service` and downstream consumers (`search-service`, `cart-service`, `order-service`) drift permanently.

The **Transactional Outbox** pattern solves this with two decoupled phases:
1. **Atomic Recording (Write Path):** `ProductService` persists the product mutation, inserts an `outbox_event` row, and marks `idempotency_key` completed inside **one PostgreSQL ACID transaction**. `ProductService` never touches `KafkaTemplate`.
2. **Asynchronous Relay (Background Poller):** A separate scheduled relay claims unpublished rows using PostgreSQL `SELECT ... FOR UPDATE SKIP LOCKED`, publishes them to Kafka (`catalog.product.v1`) with `acks=all` and producer idempotence, and marks `published_at` only after broker acknowledgement.

---

## 1. Sequence Diagrams

### 1.1 Atomic Product Mutation + Outbox Recording (Single PostgreSQL Transaction)

```mermaid
sequenceDiagram
    participant Client
    participant Controller as ProductController
    participant Service as ProductService (@Transactional)
    participant Idem as IdempotencyService
    participant Outbox as OutboxService
    participant PG as PostgreSQL (catalog_db)

    Client->>Controller: POST/PUT/DELETE /products + Idempotency-Key
    Controller->>Service: createProduct / updateProduct / softDeleteProduct
    Service->>Idem: execute(key, operation, fingerprint, action)
    Idem->>PG: INSERT idempotency_key (IN_PROGRESS) ON CONFLICT DO NOTHING
    alt Replay (rowsInserted == 0 & COMPLETED)
        Idem->>PG: SELECT idempotency_key
        Idem-->>Service: Stored IdempotencyResult (replayed=true, NO outbox row)
    else Fresh Claim (rowsInserted == 1)
        Service->>PG: INSERT/UPDATE product (saveAndFlush -> real @Version)
        alt Actual state change occurred
            Service->>Outbox: recordProductEvent(eventType, savedProduct)
            Outbox->>PG: INSERT outbox_event (id=eventId, payload=EventEnvelope JSONB, published_at=NULL)
        else No-op update or already-INACTIVE delete
            Note over Service: Skip saveAndFlush & skip outbox_event
        end
        Idem->>PG: UPDATE idempotency_key SET status=COMPLETED
        Service->>PG: COMMIT (product + outbox_event + idempotency_key atomic)
    end
    Service-->>Controller: IdempotencyResult
    Controller-->>Client: 201 / 200 / 204
```

### 1.2 Asynchronous Outbox Relay (`FOR UPDATE SKIP LOCKED` + Broker Ack)

```mermaid
sequenceDiagram
    participant Sched as OutboxRelayScheduler
    participant Batch as OutboxRelayBatchProcessor (@Transactional)
    participant PG as PostgreSQL (outbox_event)
    participant Kafka as Kafka (catalog.product.v1)

    Sched->>Batch: publishNextBatch(batchSize)
    Batch->>PG: SELECT * FROM outbox_event WHERE published_at IS NULL ORDER BY created_at, id LIMIT :n FOR UPDATE SKIP LOCKED
    PG-->>Batch: Locked unpublished rows
    loop For each claimed event
        Batch->>Kafka: send(topic="catalog.product.v1", key=aggregateId, value=payload, headers)
        alt Broker ack (acks=all within sendTimeout)
            Kafka-->>Batch: RecordMetadata (offset ack)
            Batch->>PG: Mark event.publishedAt = now()
        else Broker failure / timeout
            Kafka--xBatch: Exception
            Note over Batch: Leave published_at=NULL, increment failed metric, break batch loop
        end
    end
    Batch->>PG: COMMIT (persists published_at for acked rows, releases locks)
```

---

## 2. Event Contract (`common` Module — Contracts Only)

### Reconciling `ProductChanged` with Explicit Event Types
`docs/plans/p1-schema.md` originally sketched a single `ProductChanged` event type with a `changeType` discriminator. Prompt 1.3 refines this into **three explicit, self-describing event types** on topic `catalog.product.v1`, keyed by `product.id` (UUID string) so all events for a given product route to the same Kafka partition:

| Mutation | `outbox_event.event_type` & `EventEnvelope.eventType` | When Emitted |
| :--- | :--- | :--- |
| `POST /products` | `ProductCreated` | Fresh product created (`version = 0`) |
| `PUT /products/{id}` | `ProductUpdated` | Active product updated with **at least one field changed** (`version >= 1`) |
| `DELETE /products/{id}` | `ProductDeactivated` | Active product transitioned `ACTIVE -> INACTIVE` (not on repeated delete of `INACTIVE`) |

### Alignment with Existing `EventEnvelope<T>`
Existing [EventEnvelope.java](file:///Users/arya/Desktop/FlashKart/common/src/main/java/com/flashcart/common/event/EventEnvelope.java) (`eventId`, `eventType`, `source`, `occurredAt`, `payload`) is preserved unchanged. New pure-Java 21 contract records in `com.flashcart.common.event.catalog` (zero framework or business-logic dependencies in `common`):

- `CatalogEventContract` (constants):
  - `TOPIC_PRODUCT_V1 = "catalog.product.v1"`
  - `SOURCE_CATALOG_SERVICE = "catalog-service"`
  - `AGGREGATE_TYPE_PRODUCT = "Product"`
  - `SCHEMA_VERSION_V1 = 1`
  - `EVENT_PRODUCT_CREATED = "ProductCreated"`
  - `EVENT_PRODUCT_UPDATED = "ProductUpdated"`
  - `EVENT_PRODUCT_DEACTIVATED = "ProductDeactivated"`
- `ProductSnapshot` (Java `record`):
  - `UUID id`, `String sku`, `String name`, `String description`, `long priceCents`, `String currency`, `UUID categoryId`, `String status`, `long version`, `Instant createdAt`, `Instant updatedAt`
- `ProductEventPayload` (Java `record`):
  - `int schemaVersion` (`1`)
  - `UUID aggregateId` (`product.id`)
  - `long aggregateVersion` (`product.version`, captured **after** `saveAndFlush`)
  - `ProductSnapshot product`

### Serialized Wire Format (`outbox_event.payload` & Kafka Record Value)
`outbox_event.id` is set to `EventEnvelope.eventId` so the same `eventId` is preserved across all relay retries:
```json
{
  "eventId": "9f83a4a9-ecce-4c12-b513-4a371c3fcef0",
  "eventType": "ProductCreated",
  "source": "catalog-service",
  "occurredAt": "2026-12-10T16:45:00Z",
  "payload": {
    "schemaVersion": 1,
    "aggregateId": "d1ce0ee7-855d-4e8d-b90a-d832e8ff1f41",
    "aggregateVersion": 0,
    "product": {
      "id": "d1ce0ee7-855d-4e8d-b90a-d832e8ff1f41",
      "sku": "KBD-100",
      "name": "Mechanical Keyboard",
      "description": "Tactile switches",
      "priceCents": 12999,
      "currency": "USD",
      "categoryId": "11111111-1111-1111-1111-111111111111",
      "status": "ACTIVE",
      "version": 0,
      "createdAt": "2026-12-10T16:45:00Z",
      "updatedAt": "2026-12-10T16:45:00Z"
    }
  }
}
```
Kafka record metadata:
- **Topic:** `catalog.product.v1`
- **Key:** `aggregateId.toString()`
- **Headers:** `eventId`, `eventType`, `schemaVersion`, `aggregateId`, `source`

---

## 3. Schema & Transaction Boundaries

### No New Flyway Migration Needed
`V1__init.sql` already defines `outbox_event` (`id`, `aggregate_type`, `aggregate_id`, `event_type`, `payload JSONB`, `created_at`, `published_at`) with `chk_outbox_payload_object` and partial index `idx_outbox_event_unpublished (created_at, id) WHERE published_at IS NULL`. **V1 and V2 remain completely unmodified.**

### Atomic Write Transaction (`ProductService`)
- `createProduct`, `updateProduct`, and `softDeleteProduct` execute inside `@Transactional` + `IdempotencyService.execute(...)`.
- `OutboxService.recordProductEvent(...)` enforces **`@Transactional(propagation = Propagation.MANDATORY)`** so calling it outside an active PostgreSQL transaction fails fast with `IllegalTransactionStateException`—guaranteeing outbox rows can never be written outside the business transaction.
- Outbox recording runs **immediately after** `productRepository.saveAndFlush(entity)` so `saved.getVersion()` reflects the actual PostgreSQL-committed `@Version`.
- **Serialization failure atomicity:** If Jackson JSON serialization fails inside `OutboxService`, an unchecked `IllegalStateException` propagates out of the `@Transactional` boundary, rolling back `product`, `outbox_event`, and `idempotency_key` together.
- **Zero-event invariants:**
  - Idempotency replay → `IdempotencyService` returns stored response before invoking `action` → **0 outbox events**.
  - No-op `PUT /products/{id}` (all canonical fields `sku`, `name`, `description`, `priceCents`, `currency`, `categoryId` identical to current `ProductEntity`) → skips `updateDetails`, skips `saveAndFlush`, skips outbox recording, returns `200 OK` with current `ProductResponse` → **0 outbox events**.
  - Repeated `DELETE /products/{id}` on already-`INACTIVE` product → skips `deactivate`/`saveAndFlush`, skips outbox recording, returns `204` → **0 outbox events**.
  - Validation failure, missing category/product, stale version, duplicate SKU, serialization failure, or any post-flush runtime failure → entire transaction rolls back (`product` + `outbox_event` + `idempotency_key`) → **0 outbox events**.

### Relay Transaction (`OutboxRelayScheduler` → `OutboxRelayBatchProcessor`)
- **Separate Spring beans** eliminate `@Transactional` self-invocation bugs: `OutboxRelayScheduler` (`@Scheduled`) calls `OutboxRelayBatchProcessor.publishNextBatch(batchSize)` (`@Transactional(timeout = ...)`).
- **Verbatim publication:** The relay publishes the exact `outbox_event.payload` JSON string stored in PostgreSQL rather than re-reading `product` or reconstructing the envelope, preserving point-in-time snapshot fidelity and identical `eventId` across retries.
- Row ownership is held by PostgreSQL `FOR UPDATE SKIP LOCKED` for the duration of `publishNextBatch`.
- **Partial batch failure:** Events are published sequentially inside the claimed batch. If event *k* fails or times out, we **break** out of the batch loop and commit the transaction so events *1..k-1* (already acknowledged by Kafka) have `published_at` persisted, while events *k..N* remain `published_at IS NULL` for retry on the next poll—never silently discarded.
- **Timeout budgets & lock duration:** `sendTimeoutMs = 5000`, Kafka `request.timeout.ms = 5000`, `delivery.timeout.ms = 10000`, `max.block.ms = 5000`, and relay `@Transactional(timeout = 30)` with default `batchSize = 50`. Breaking on first broker failure prevents holding locks for `batchSize × sendTimeoutMs` during an outage; if individual slow-but-succeeding sends exceed the 30s transaction budget, PostgreSQL aborts the relay transaction and already-acked events are safely redelivered with the same `eventId`.
- **Committed-publication metrics:** `catalog.outbox.published` is incremented **only after the relay transaction commits** (e.g., after `publishNextBatch` commits cleanly or via `TransactionSynchronization.afterCommit`), preventing over-counting when a DB rollback occurs after Kafka acknowledgement.
- **Starvation / poison-pill risk:** Because polling orders by `(created_at, id)`, a permanently unpublishable row stays at the head of the queue. Mitigated operationally via `catalog.outbox.publish.failed` and `catalog.outbox.oldest.pending.age.seconds` alerts and `SKIP LOCKED` across multiple workers; a future V3 migration can add `attempt_count` / `next_retry_at` / DLQ if poison-pill isolation is needed.
- **Multi-instance behavior:** Multiple `catalog-service` replicas safely poll concurrently because `SKIP LOCKED` partitions unlocked rows across workers without blocking or double-claiming.

---

## 4. Reliability, Failure Scenarios & Backfill Strategy

| Failure Scenario | Behavior |
| :--- | :--- |
| **Crash/DB error after `saveAndFlush` before commit** | PostgreSQL rolls back `product`, `outbox_event`, and `idempotency_key` atomically. Zero orphaned events; client can retry safely. |
| **Kafka broker unavailable / send timeout** | `KafkaTemplate.send(...).get(sendTimeout)` throws; `published_at` remains `NULL`, failure counter increments, row is retried on next poll. |
| **Crash or DB rollback *after* Kafka ack, *before* PostgreSQL commit** | Row remains `published_at IS NULL`. Next poll republishes the exact same payload with the **exact same `eventId`** (at-least-once delivery). |
| **Concurrent relay workers** | `FOR UPDATE SKIP LOCKED` assigns disjoint subsets of unpublished rows to each worker transaction. |

- **Why Kafka producer idempotence is not end-to-end exactly-once:** `acks=all` + `enable.idempotence=true` prevents duplicates caused by network retries *within a single producer session/send*. It cannot prevent a second `send()` triggered by a relay retry after a PostgreSQL commit failure or JVM crash. Therefore end-to-end delivery is **at-least-once**.
- **Out-of-order aggregate versions:** Concurrent transactions (Tx1 acquires earlier `created_at` than Tx2 but commits later) or concurrent `SKIP LOCKED` relay workers can deliver `aggregateVersion = 2` before `aggregateVersion = 1`. Downstream consumers (e.g., `search-service`) must implement **version-aware idempotency**: deduplicate by `eventId` and ignore any event where `event.aggregateVersion <= currentAppliedVersion`.
- **Future initial-indexing / backfill strategy:** Products created before Prompt 1.3 (or new consumers onboarding later) lack historical `outbox_event` rows. A future backfill job will page through `product` ordered by `(created_at, id)` and emit snapshot events carrying each product's current `version` (or bulk-index into Elasticsearch with external versioning `version_type=external`), which is safe alongside live events because version-aware consumers ignore older versions.

---

## 5. Configuration & Observability

### Dependencies (`catalog-service/pom.xml`, BOM-managed by Spring Boot `3.5.16`)
- `org.springframework.kafka:spring-kafka`
- `org.testcontainers:kafka` (`test` scope, using pinned `apache/kafka:3.9.2` `linux/arm64` image via `org.testcontainers.kafka.KafkaContainer`)

### Configuration (`catalog-service/src/main/resources/application.yml`)
- `spring.kafka.bootstrap-servers: ${KAFKA_BOOTSTRAP_SERVERS:127.0.0.1:9094}` *(Docker internal: `kafka:9092`)*
- Producer reliability: `acks: all`, `properties.enable.idempotence: true`, `retries: 3`, `properties.request.timeout.ms: 5000`, `properties.delivery.timeout.ms: 10000`, `properties.max.block.ms: 5000`, `properties.max.in.flight.requests.per.connection: 5`, `StringSerializer` for key and value.
- Outbox properties (`flashcart.outbox.*`):
  - `relay.enabled: ${OUTBOX_RELAY_ENABLED:true}`
  - `relay.poll-interval-ms: ${OUTBOX_POLL_INTERVAL_MS:1000}`
  - `relay.batch-size: ${OUTBOX_BATCH_SIZE:50}`
  - `relay.send-timeout-ms: ${OUTBOX_SEND_TIMEOUT_MS:5000}`
  - `relay.transaction-timeout-seconds: ${OUTBOX_TX_TIMEOUT_SECONDS:30}`
  - `topic.name: ${OUTBOX_PRODUCT_TOPIC:catalog.product.v1}`
  - `topic.partitions: ${OUTBOX_PRODUCT_TOPIC_PARTITIONS:3}`
  - `topic.replicas: ${OUTBOX_PRODUCT_TOPIC_REPLICAS:1}`
  - `topic.auto-create: ${OUTBOX_TOPIC_AUTO_CREATE:true}`
- **Test isolation (preserving Flyway, Hibernate & Testcontainers):** Do **not** shadow `src/main/resources/application.yml` with a partial `src/test/resources/application.yml` (which would drop `spring.flyway.enabled` and `spring.jpa.hibernate.ddl-auto: validate`). Instead, configure Maven Surefire system properties (`flashcart.outbox.relay.enabled=false`, `flashcart.outbox.topic.auto-create=false`) in `catalog-service/pom.xml` (Checkpoint 1.3.2) so all existing tests inherit the exact main `application.yml` (Flyway, Hibernate, Actuator) while staying isolated from Kafka; Kafka integration tests explicitly enable the relay and bind `spring.kafka.bootstrap-servers` via `@ServiceConnection` / `@TestPropertySource`.

### Micrometer Metrics & Structured Logs
- `catalog.outbox.recorded` (Counter, tag `eventType`)
- `catalog.outbox.published` (Counter, tag `eventType`)
- `catalog.outbox.publish.failed` (Counter, tag `eventType`)
- `catalog.outbox.pending` (Gauge — count of rows where `published_at IS NULL`)
- `catalog.outbox.oldest.pending.age.seconds` (Gauge — seconds since `MIN(created_at)` where `published_at IS NULL`, `0` when empty)
- Structured SLF4J logs including `eventId`, `aggregateId`, `eventType`, `aggregateVersion`, and `batchSize`.

---

## 6. Planned File List & Verification Checkpoints

### Complete File List (17 files)
**`common` (3 new):**
1. `common/src/main/java/com/flashcart/common/event/catalog/CatalogEventContract.java`
2. `common/src/main/java/com/flashcart/common/event/catalog/ProductSnapshot.java`
3. `common/src/main/java/com/flashcart/common/event/catalog/ProductEventPayload.java`

**`catalog-service` production (9 new / 4 modified):**
4. `catalog-service/pom.xml` *(modify: add `spring-kafka`, `testcontainers:kafka`)*
5. `catalog-service/src/main/resources/application.yml` *(modify: Kafka producer + `flashcart.outbox.*`)*
6. `catalog-service/src/main/java/com/flashcart/catalog/domain/OutboxEventEntity.java` *(new)*
7. `catalog-service/src/main/java/com/flashcart/catalog/repository/OutboxEventRepository.java` *(new)*
8. `catalog-service/src/main/java/com/flashcart/catalog/outbox/OutboxProperties.java` *(new)*
9. `catalog-service/src/main/java/com/flashcart/catalog/outbox/OutboxKafkaConfig.java` *(new)*
10. `catalog-service/src/main/java/com/flashcart/catalog/outbox/OutboxMetrics.java` *(new)*
11. `catalog-service/src/main/java/com/flashcart/catalog/outbox/OutboxService.java` *(new)*
12. `catalog-service/src/main/java/com/flashcart/catalog/outbox/OutboxRelayBatchProcessor.java` *(new)*
13. `catalog-service/src/main/java/com/flashcart/catalog/outbox/OutboxRelayScheduler.java` *(new)*
14. `catalog-service/src/main/java/com/flashcart/catalog/service/ProductService.java` *(modify: record outbox events + no-op update guard)*
15. `catalog-service/src/main/java/com/flashcart/catalog/CatalogServiceApplication.java` *(modify: `@EnableScheduling` + `@EnableConfigurationProperties(OutboxProperties.class)`)*

**`catalog-service` tests (4 new / 1 modified):**
16. `catalog-service/src/test/resources/application.yml` *(new: isolate non-Kafka tests from broker)*
17. `catalog-service/src/test/java/com/flashcart/catalog/service/ProductServiceTest.java` *(modify: verify outbox recording & no-op guard)*
18. `catalog-service/src/test/java/com/flashcart/catalog/outbox/OutboxRelayBatchProcessorTest.java` *(new: unit tests for partial failure, retry eligibility, metrics)*
19. `catalog-service/src/test/java/com/flashcart/catalog/CatalogOutboxIntegrationTest.java` *(new: PostgreSQL 16 + `apache/kafka:3.9.2` Testcontainers end-to-end, rollback, ack-then-rollback duplicate `eventId`, and concurrent `SKIP LOCKED` workers)*

### Implementation Checkpoints
1. **Checkpoint 1.3.1 — Event Contracts (`common`) & Atomic Outbox Recording:**
   - Add `CatalogEventContract`, `ProductSnapshot`, `ProductEventPayload`, `OutboxEventEntity`, `OutboxEventRepository`, `OutboxService`, and wire `ProductService` (with no-op update guard) + `ProductServiceTest`.
   - *Verify:* `./mvnw -pl common,catalog-service -am verify` (all 83+ tests green, zero Kafka dependency yet).
2. **Checkpoint 1.3.2 — Kafka Producer, Topic Provisioning, Outbox Relay & Metrics:**
   - Add `spring-kafka`, `testcontainers:kafka`, `application.yml` + test isolation config, `OutboxProperties`, `OutboxKafkaConfig`, `OutboxMetrics`, `OutboxRelayBatchProcessor`, `OutboxRelayScheduler`, and `OutboxRelayBatchProcessorTest`.
   - *Verify:* `./mvnw -pl catalog-service -am verify` (existing 83 tests remain isolated and green + new relay unit tests pass).
3. **Checkpoint 1.3.3 — PostgreSQL 16 + Kafka Testcontainers Integration & Concurrency Tests:**
   - Implement `CatalogOutboxIntegrationTest` verifying real Kafka consumption (`ProductCreated`, `ProductUpdated`, `ProductDeactivated` with key, `eventId`, `aggregateVersion`, full snapshot), atomic rollback on injected failure, zero duplicate events on replay/no-op/failure, failed publish + retry, ack-then-DB-rollback duplicate with identical `eventId`, and concurrent `SKIP LOCKED` relay workers.
   - *Verify:* `./mvnw -pl catalog-service -am -Dtest=CatalogOutboxIntegrationTest -Dsurefire.failIfNoSpecifiedTests=false test` and `./mvnw -pl catalog-service -am verify`.
4. **Checkpoint 1.3.4 — Full Reactor Verification & Local Runtime Smoke Check:**
   - Run `./mvnw clean verify`, start `catalog-service` against local `127.0.0.1:5436` + `127.0.0.1:9094`, verify `catalog.product.v1` topic and consumed events, verify `outbox_event.published_at` and `/actuator/prometheus` outbox metrics, stop cleanly, and update this plan with actual results.

---

## 7. Checkpoint 1.3.1–1.3.3 Actual Verification Results

### Test Suite Totals (`catalog-service`)
- **Previous baseline (end of Checkpoint 1.3.2):** 97 tests (`90` through 1.3.1 + `7` in `OutboxRelayBatchProcessorTest`).
- **New Checkpoint 1.3.3 Testcontainers Kafka + PostgreSQL 16 tests (+11 executions):**
  - `CatalogOutboxIntegrationTest`: **3/3** (effective config override & isolation, full `ProductCreated`/`ProductUpdated`/`ProductDeactivated` Kafka delivery + headers + JSON + committed metrics, zero-duplicate invariants for replays/no-op/repeated delete/failed requests).
  - `CatalogOutboxReliabilityIntegrationTest`: **6/6** (Kafka ack followed by PostgreSQL rollback producing at-least-once duplicate with identical `eventId`, partial batch failure committing acked prefix + retry, concurrent `SKIP LOCKED` relay workers ×3 `@RepeatedTest`, atomic business rollback with zero Kafka events and zero `recorded` metric inflation).
  - `CatalogKafkaOutageRecoveryIntegrationTest`: **2/2** (genuine Docker-paused Kafka broker outage + HTTP 201 writes + recovery publish, and clean application startup + HTTP 201 writes when Kafka is unreachable at boot).
- **Total verified in `./mvnw -pl catalog-service -am verify`:** **108/108 passed** (0 failures, 0 errors, 0 skipped).

### Bugs Caught & Fixed During Checkpoint 1.3.3
1. **Spring vs. Apache `KafkaException` catch gap:** Real Kafka container pause/unpause revealed that synchronous `KafkaTemplate.send()` failures (e.g., `max.block.ms` timeout) throw `org.springframework.kafka.KafkaException` rather than `org.apache.kafka.common.KafkaException`. Updated `OutboxRelayBatchProcessor` to catch both while still propagating `DataAccessException`.
2. **Batch deadline accounting for `send()` blocking:** Moved `effectiveTimeoutMs` calculation after `kafkaTemplate.send(record)` returns so metadata-fetch blocking counts against the batch transaction budget.
3. **Testcontainers teardown ordering:** Added `@DirtiesContext(classMode = AFTER_CLASS)` on Kafka integration tests so Spring stops `OutboxRelayScheduler`, `KafkaProducer`, and HikariCP gracefully before `@Testcontainers` stops Docker containers.

### Operational Topic Provisioning & Known Limitations
- **Topic provisioning when Kafka is down at startup:** With `spring.kafka.admin.fail-fast=false`, `catalog-service` starts cleanly and serves writes even if Kafka is unreachable at boot. Automatic topic creation by `KafkaAdmin` is best-effort and not guaranteed to recover custom partition/replica counts if the broker was down at startup. In production or after an offline-broker start, provision the topic explicitly before/during broker recovery:
  ```bash
  kafka-topics.sh --bootstrap-server <bootstrap> --create --if-not-exists \
    --topic catalog.product.v1 --partitions 3 --replication-factor 1
  ```
- **Delivery & ordering semantics:** Delivery is strictly **at-least-once** (not exactly-once), and aggregate-version ordering is best-effort under concurrent writes/workers; downstream consumers must deduplicate by `eventId` and ignore stale `aggregateVersion`.
- **Single-broker, poison-event, and retention limitations:** Local/test Kafka runs single-broker (`replicas=1`); permanently unpublishable poison events remain at the head of `(created_at, id)` until resolved (monitored via `catalog.outbox.publish.failed` and `catalog.outbox.oldest.pending.age.seconds`); published `outbox_event` archival/purging and `idempotency_key.expires_at` enforcement remain deferred.
