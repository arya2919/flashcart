# Phase 8 — Kafka Listeners, Producers & Outbox Audit (`p8-kafka-audit`)

> **Status:** Approved — Migration Order Locked for Prompt 8.2.  
> **Scope:** Full read-only audit of all Kafka consumers, producers, outbox integrations, error/DLT handlers, outage recovery behavior, metrics, live broker topics, and committed consumer group offsets across all FlashCart modules (`api-gateway`, `cart-service`, `catalog-service`, `search-service`, `inventory-service`, `order-service`, `payment-service`, `outbox-starter`, `common`).  
> **Non-Kafka Modules Confirmed:** `api-gateway` and `cart-service` have **no** Kafka listeners, producers, or outbox tables.

---

## 1. Kafka Consumers (Listeners) Inventory

| Dimension | `search-service` (`ProductEventKafkaListener`) | `inventory-service` (`InventoryCommandConsumer`) | `payment-service` (`PaymentCommandConsumer`) | `order-service` (`OrderSagaReplyConsumer`) |
| :--- | :--- | :--- | :--- | :--- |
| **Source Topic(s)** | `catalog.product.v1` | `inventory.commands.v1` | `payment.commands.v1` | `inventory.events.v1`, `payment.events.v1` |
| **Consumer Group** | `search-service-indexer-v1` (explicit on `@KafkaListener` & YAML) | `inventory-saga-consumer` (YAML only) | `payment-saga-consumer` (YAML only) | `order-saga-orchestrator` (YAML only) |
| **Listener ID** | Explicit: `catalogProductIndexer` | Implicit (Spring auto-generated) | Implicit (Spring auto-generated) | Implicit (Spring auto-generated) |
| **Partition Key** | `productId` (UUID string) | `orderId` (UUID string) | `orderId` (UUID string) | `orderId` (UUID string) |
| **Serialization** | `StringDeserializer` (key & value) -> `ObjectMapper` -> `EventEnvelope<ProductEventPayload>` | `StringDeserializer` (key & value) -> `ObjectMapper` -> `SagaMessage<?>` (`String payload` only; Kafka headers dropped at listener boundary) | `StringDeserializer` (key & value) -> `ObjectMapper` -> `SagaMessage<?>` (`String payload` only; Kafka headers dropped) | `StringDeserializer` (key & value) -> `ObjectMapper` -> `SagaMessage<?>` (`String payload` only; Kafka headers dropped) |
| **Ack Mode & Auto-Commit** | `AckMode.RECORD`, `enable-auto-commit: false`, `auto-offset-reset: earliest`, `max.poll.interval.ms: 300000` | `AckMode.RECORD`, `enable-auto-commit: false`, `auto-offset-reset: earliest` (default `max.poll.interval.ms: 300000`) | `AckMode.RECORD`, `enable-auto-commit: false`, `auto-offset-reset: earliest` | `AckMode.RECORD`, `enable-auto-commit: false`, `auto-offset-reset: earliest` |
| **Transaction Boundaries** | No DB transaction; synchronous Elasticsearch REST call (`external` versioned index write) | Single PostgreSQL ACID tx (`processed_message` + stock/reservation + `outbox_event`); JDBC `Savepoint` rolls back partial multi-SKU `OUT_OF_STOCK` while committing failure reply | **Split transactions:** Tx1 claims `payment_command_inbox` (`IN_PROGRESS`) & `payment`; HTTP gateway call runs **outside any DB tx** (`2s` read timeout); Tx2 commits outcome + `outbox_event` | Single PostgreSQL ACID tx (`saga_inbox` + `saga_state` `FOR UPDATE` + `orders` + `order_status_history` + `outbox_event`) |
| **Offset Commit Behavior** | Committed after: (a) ES `INDEXED`, (b) ES `VERSION_CONFLICT` (stale/dup), or (c) synchronous DLT `.get(5s)` success. **Uncommitted** on DLT publish failure or ES outage pause. | Committed after handler returns OR after `DeadLetterPublishingRecoverer` succeeds (`commitRecovered=true` default). | Committed after handler returns (including `WAITING_RECONCILIATION`) OR after `DeadLetterPublishingRecoverer` succeeds. | Committed after handler returns OR after `DeadLetterPublishingRecoverer` succeeds. |
| **Retry Policy** | `ExponentialBackOffWithMaxRetries(3)`: `500ms`, `2.0x`, max `5000ms` (~`3.5s` total). Non-retryable: `NonRetryableEventException`. | `FixedBackOff(300L, 3L)` (`900ms` total!). Non-retryable: `IllegalArgumentException` only. | `FixedBackOff(300L, 3L)` (`900ms` total!). Non-retryable: `IllegalArgumentException` only. | `FixedBackOff(300L, 3L)` (`900ms` total!). Non-retryable: `IllegalArgumentException` only. |
| **DLT Topic & Headers** | `catalog.product.v1.dlt` (**lowercase `.dlt`**); custom sync `KafkaTemplate.send().get(5s)` preserving original headers + custom `dlt-original-*` / `dlt-exception-*` headers; **partition key preserved, partition not pinned**. | `inventory.commands.v1.DLT` (**uppercase `.DLT`**); Spring `DeadLetterPublishingRecoverer` pinned to `record.partition()`; standard `kafka_dlt-*` headers. | `payment.commands.v1.DLT` (**uppercase `.DLT`**); Spring `DeadLetterPublishingRecoverer` pinned to `record.partition()`; standard `kafka_dlt-*` headers. | `order.saga.replies.v1.DLT` (**uppercase `.DLT`**, shared across 2 source topics); Spring `DeadLetterPublishingRecoverer` pinned to `record.partition()`; standard `kafka_dlt-*` headers. |
| **Infrastructure Outage Recovery** | **Container Pause + Health Probe:** On exhausted transient retries, `ConsumerOutageRecoveryManager.pauseForOutage(...)` pauses container, keeps offset uncommitted, probes ES every `5s`, bootstraps index/alias, and resumes. Healthy records **never** go to DLT. | **None.** If PostgreSQL is unavailable for `> 900ms`, **healthy commands are routed to `.DLT` and their source offsets are committed**. | **None** for PostgreSQL outages (`> 900ms` sends healthy commands to `.DLT` & commits offset). Gateway timeouts are safely handled inside business logic (`UNKNOWN` + `PaymentReconciliationService`). | **None.** If PostgreSQL is unavailable for `> 900ms`, **healthy replies are routed to `.DLT` and their source offsets are committed**. |
| **Idempotency** | Stateless external versioning in Elasticsearch: document ID = `productId`, `version = aggregateVersion + 1`, `versionType = external`. `409 Conflict` treated as idempotent no-op. | `processed_message` PK (`message_id`) + order-level `reservation_order` idempotency; replays original `reply_event_id`. | `payment_command_inbox` PK (`message_id`) + `payment(order_id UNIQUE)` + stable gateway keys `charge:{orderId}` / `refund:{orderId}`. | `saga_inbox` PK (`message_id`) + `saga_state` expected reply/operation check + `version` check. |
| **Consumer Metrics** | `search_indexer_events_processed_total{eventType, outcome(indexed\|conflict\|dlt)}`, `search_indexer_es_duration_seconds`, `search_indexer_event_lag_seconds`, `search_indexer_infrastructure_pauses_total`. | **None** (no Kafka consumer processed, lag, retry, or DLT counters). | **None** (no Kafka consumer processed, lag, retry, or DLT counters). | **None** (no Kafka consumer processed, lag, retry, or DLT counters; only domain `saga_*` counters). |

---

## 2. Kafka Producers & Outbox Integrations Inventory

All four producing services use **PostgreSQL transactional outbox** (`outbox_event`, `SELECT ... FOR UPDATE SKIP LOCKED`, `acks=all`, `enable.idempotence=true`, `retries=3`, `request.timeout.ms=5000`, `delivery.timeout.ms=10000`, `max.block.ms=5000`, `StringSerializer`).

| Dimension | `catalog-service` (Legacy Wrapper over `outbox-starter`) | `inventory-service` (`outbox-starter` Auto-Config) | `payment-service` (`outbox-starter` Auto-Config) | `order-service` (`outbox-starter` Auto-Config) | `search-service` (Direct DLT Producer Only) |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Target Topic(s)** | `catalog.product.v1` | `inventory.events.v1` | `payment.events.v1` | Default `order.events.v1`; `eventType` map: `Reserve/Confirm/ReleaseInventory` -> `inventory.commands.v1`, `Charge/RefundPayment` -> `payment.commands.v1` | `catalog.product.v1.dlt` (poison DLT only) |
| **Partition Key** | `aggregateId` (`productId`) | `aggregateId` (`orderId`) | `aggregateId` (`orderId`) | `aggregateId` (`orderId`) | Original `record.key()` (`productId`) |
| **Relay Architecture** | Bespoke `OutboxRelayBatchProcessor` (`@Transactional`, JPA adapter) instantiating `OutboxRelayProcessor` per poll + bespoke `OutboxRelayScheduler` + `OutboxMetrics`. | Auto-configured `JdbcOutboxStore` + `OutboxRelayProcessor` + `OutboxRelayPollingScheduler` + `OutboxRelayMetrics`. | Auto-configured `JdbcOutboxStore` + `OutboxRelayProcessor` + `OutboxRelayPollingScheduler` + `OutboxRelayMetrics`. | Auto-configured `JdbcOutboxStore` + `OutboxRelayProcessor` + `OutboxRelayPollingScheduler` + `OutboxRelayMetrics`. | Synchronous `KafkaTemplate.send().get(5s)` inside `SearchKafkaConfig`. |
| **Headers** | `eventId`, `eventType`, `aggregateId`, `schemaVersion=1`, `source=catalog-service` | `eventId`, `eventType`, `aggregateId`, `schemaVersion=1`, `source=inventory-service` | `eventId`, `eventType`, `aggregateId`, `schemaVersion=1`, `source=payment-service` | `eventId`, `eventType`, `aggregateId`, `schemaVersion=1`, `source=order-service` | Original headers + `dlt-original-topic/partition/offset`, `dlt-exception-class/message` |
| **Transaction & Broker Outage** | Single DB tx (`30s` timeout, `2s` commit headroom, `5s` send timeout). On Kafka error: stops batch, leaves failed & remaining rows `published_at IS NULL`, commits already-published rows. | Same (`OutboxRelayProcessor` via `TransactionTemplate`). | Same (`OutboxRelayProcessor` via `TransactionTemplate`). | Same (`OutboxRelayProcessor` via `TransactionTemplate`). | No DB tx; throws `IllegalStateException` on send failure so Kafka offset stays uncommitted. |
| **Metrics** | `outbox_pending_events`, `catalog_outbox_pending` (legacy), `catalog_outbox_events_recorded_total`, `catalog_outbox_events_published_total`, `catalog_outbox_publish_failures_total`. *(Note: lacks `outbox_oldest_pending_age_seconds`!)* | `outbox_pending_events`, `outbox_oldest_pending_age_seconds`, `inventory_outbox_published_total`, `inventory_outbox_publish_failed_total`. | `outbox_pending_events`, `outbox_oldest_pending_age_seconds`, `payment_outbox_published_total`, `payment_outbox_publish_failed_total`. | `outbox_pending_events`, `outbox_oldest_pending_age_seconds`, `order_outbox_published_total`, `order_outbox_publish_failed_total`. | `search_indexer_events_processed_total{outcome="dlt"}` |
| **Producer Safety Gap** | `max.in.flight.requests.per.connection: 5` + `enable.idempotence: true` (safe). | Safe (`acks=all`, `enable.idempotence=true`). | Safe (`acks=all`, `enable.idempotence=true`). | Safe (`acks=all`, `enable.idempotence=true`). | **Missing `max.in.flight.requests.per.connection` explicit setting** (uses Kafka default `5`, compatible with `enable.idempotence=true`). |

---

## 3. Live Broker Topics & Committed Offsets Snapshot (`flashcart-kafka-1`)

Inspected directly against the running local Kafka KRaft broker (`127.0.0.1:9094`):

- **10 User Topics** (all `PartitionCount: 3`, `ReplicationFactor: 1`, `min.insync.replicas=1`):
  - `catalog.product.v1`, `catalog.product.v1.dlt`
  - `inventory.commands.v1`, `inventory.commands.v1.DLT`, `inventory.events.v1`
  - `payment.commands.v1`, `payment.commands.v1.DLT`, `payment.events.v1`
  - `order.events.v1`, `order.saga.replies.v1.DLT`
- **4 Committed Consumer Groups (all `LAG = 0`):**
  - `search-service-indexer-v1` on `catalog.product.v1`: **10,000 committed offsets** (P0=`3322`, P1=`3318`, P2=`3360`).
  - `inventory-saga-consumer` on `inventory.commands.v1`: 6 committed offsets (P1=`4`, P2=`2`).
  - `payment-saga-consumer` on `payment.commands.v1`: 5 committed offsets (P1=`3`, P2=`2`).
  - `order-saga-orchestrator` on `inventory.events.v1` (6) and `payment.events.v1` (5).

> **Critical Migration Constraint:** Changing any existing consumer group ID without migrating committed offsets will trigger `auto-offset-reset: earliest` and replay historical traffic (e.g., all 10,000 catalog events in `search-service`, or historical Saga commands/replies).

---

## 4. Service-Specific Processing Requirements (Must Not Be Flattened)

A shared Kafka consumer starter/convention **must accommodate**—not erase—four distinct service semantics:
1. **`search-service` (Elasticsearch Projection):** No local DB; relies on ES external versioning (`aggregateVersion + 1`), requires ES health probing + `ensureIndexAndAliasReady()` before resuming a paused listener, and supports dual-writing during zero-downtime reindexing.
2. **`inventory-service` (Transactional Participant):** Single ACID PostgreSQL transaction with JDBC `Savepoint` rollback for partial multi-SKU `OUT_OF_STOCK` failures so `processed_message` + `InventoryReservationFailed` still commit atomically.
3. **`payment-service` (Split-Transaction Participant):** **Never** holds a DB transaction during the `2s` payment gateway HTTP call; maps timeouts to `UNKNOWN` + `WAITING_RECONCILIATION` (which is a *valid* committed offset, not a Kafka retry). Only PostgreSQL unavailability should trigger Kafka retry/pause.
4. **`order-service` (Multi-Topic Orchestrator):** Consumes **two** topics (`inventory.events.v1`, `payment.events.v1`) in one listener, locks `saga_state` via `FOR UPDATE`, and routes poison messages to `order.saga.replies.v1.DLT`.

---

## 5. Ranked Inconsistencies by Risk

| Rank | Severity | Risk Category | Inconsistency Found | Impact |
| :--- | :--- | :--- | :--- | :--- |
| **1** | **P0 (Critical)** | **Data Loss / Availability** | **Saga consumers (`inventory`, `payment`, `order`) route healthy records to `.DLT` and commit offsets after `900ms` (`3 x 300ms`) during a PostgreSQL outage** — unlike `search-service`, which pauses the container and keeps offsets uncommitted until infrastructure recovers. | A brief 2-second PostgreSQL failover or connection-pool blip silently dumps healthy Saga commands/replies into `.DLT` and advances offsets, stalling orders into watchdog retries or `MANUAL_INTERVENTION`. |
| **2** | **P1 (High)** | **Availability / Observability** | **Zero Kafka consumer or DLT metrics in `inventory-service`, `payment-service`, and `order-service`.** | Silent DLT accumulation goes completely undetected in Prometheus/alerting; no visibility into consumer processing latency, retry counts, or DLT rate across the Checkout Saga. |
| **3** | **P1 (High)** | **Data Loss / Duplicate Effect** | **Inconsistent exception classification & short `FixedBackOff(300ms, 3)` in Saga consumers** vs. `ExponentialBackOffWithMaxRetries(500ms, 2x, 5s)` + explicit `NonRetryableEventException` in `search-service`. | Deserialization/validation errors not wrapped in `IllegalArgumentException` waste retries; transient DB lock/deadlock errors only get `900ms` before DLT eviction. |
| **4** | **P2 (Medium)** | **Availability / Operations** | **DLT naming & header divergence:** `catalog.product.v1.dlt` (lowercase `.dlt`, custom `dlt-original-*` headers, unpinned partition) vs. `*.DLT` (uppercase `.DLT`, Spring `kafka_dlt-*` headers, pinned `record.partition()`). | Automated DLT replay tooling and alerting rules cannot apply one uniform naming/header contract across all services. |
| **5** | **P2 (Medium)** | **Availability / Operations** | **Implicit `@KafkaListener` IDs & dropped Kafka headers in Saga consumers** (`onCommand(String payload)` instead of `ConsumerRecord<String, String>`). | Listeners cannot be reliably paused/resumed by deterministic ID during outages, and Kafka headers (`eventId`, `correlationId`, `eventType`) are ignored at the consumer boundary instead of logged/validated in MDC. |
| **6** | **P3 (Low)** | **Observability / Maintainability** | **`catalog-service` still uses a legacy JPA wrapper (`OutboxRelayBatchProcessor` / `OutboxMetrics`)** instead of `OutboxRelayMetrics`, missing `outbox_oldest_pending_age_seconds` and duplicating `OutboxRelayProcessor` instantiation per poll. | Minor observability gap (`outbox_oldest_pending_age_seconds` missing on `catalog-service`) and extra maintenance surface; functionally sound today. |
| **7** | **P3 (Low)** | **Duplicate Effect (Bounded)** | **Multi-record outbox batch transaction (`OutboxRelayProcessor`) marks `published_at` at batch commit:** if a service crashes *after* `kafkaTemplate.send().get()` for record #10 but *before* PostgreSQL `COMMIT` of the 50-row batch, records #1–#10 are re-published on restart with the same `eventId`. | Expected at-least-once trade-off; already mitigated by idempotent consumers (`external` ES versioning, `processed_message`, `payment_command_inbox`, `saga_inbox`), but worth documenting as an intentional design invariant. |

---

## 6. Approved Migration Order & Preserved Behavior (Prioritizing Data-Loss & Duplicate-Effect Risks)

### Approved Migration Order
1. **Stage 1 — Shared Kafka Consumer Reliability Primitives (Data-Loss & Duplicate-Effect Foundation):**
   - Introduce shared, opt-in Kafka consumer reliability primitives (unified non-retryable poison-message classification, exponential backoff defaults, container pause-on-outage + pluggable health-probe resume manager, synchronous DLT send verification so source offsets are **never** committed if DLT publication fails, deterministic listener IDs, and standardized low-cardinality Prometheus metrics: `kafka_consumer_records_total{topic,outcome}`, `kafka_consumer_dlt_total{topic}`, `kafka_consumer_outage_pauses_total{listener}`).
   - **Zero breaking changes:** Does not alter existing event schemas, topic names, consumer group IDs, or committed offsets.
2. **Stage 2 — Harden Saga Consumers First (`inventory-service`, `payment-service`, `order-service` — Closes P0 Data-Loss Risk):**
   - Replace `FixedBackOff(300L, 3L)` + unconditional `.DLT` eviction with exponential backoff, explicit non-retryable poison classification, PostgreSQL health-probe container pause/resume (healthy Saga commands/replies **never** evicted to `.DLT` during DB outages and offsets remain uncommitted), explicit `@KafkaListener(id = ...)`, `ConsumerRecord<String, String>` header/MDC propagation, and consumer/DLT/pause Prometheus metrics.
   - Preserve exact consumer group IDs (`inventory-saga-consumer`, `payment-saga-consumer`, `order-saga-orchestrator`), topic names, `.DLT` names, and each service's transaction/idempotency boundaries.
3. **Stage 3 — Align DLT Header & Replay Metadata (Non-Breaking Additive Contract):**
   - Ensure consistent DLT provenance headers and synchronous send guarantees across all consumers while preserving `catalog.product.v1.dlt` and `*.DLT` topic names (no disruptive topic renames).
4. **Stage 4 — Align `catalog-service` Outbox Metrics (Low-Risk Observability Parity):**
   - Expose `outbox_oldest_pending_age_seconds` in `catalog-service` alongside all existing `catalog_outbox_*` metrics with zero changes to catalog event contracts or existing passing catalog tests.

### Non-Negotiable Preserved Behavior Contract
- **Event Contracts:** Preserve `EventEnvelope<ProductEventPayload>` (`catalog.product.v1`, `schemaVersion=1`) and `SagaMessage<T>` (`schemaVersion=1`, `messageId`, `orderId`, `correlationId`, `causationId`, `operationKey`) unchanged.
- **Consumer Group IDs & Committed Offsets:** Preserve `search-service-indexer-v1` (10,000 committed offsets), `inventory-saga-consumer`, `payment-saga-consumer`, and `order-saga-orchestrator` unchanged.
- **Active Topic & DLT Names:** Preserve `catalog.product.v1`, `catalog.product.v1.dlt`, `inventory.commands.v1`, `inventory.commands.v1.DLT`, `inventory.events.v1`, `payment.commands.v1`, `payment.commands.v1.DLT`, `payment.events.v1`, `order.events.v1`, and `order.saga.replies.v1.DLT` (all 3 partitions, keyed by `productId` or `orderId`).
- **Idempotency Mechanisms:** Preserve Elasticsearch `aggregateVersion + 1` external versioning (`search-service`), `processed_message` + `reservation_order` (`inventory-service`), `payment_command_inbox` + `payment(order_id UNIQUE)` + `charge:{orderId}` / `refund:{orderId}` (`payment-service`), and `saga_inbox` + `saga_state` version/step validation (`order-service`).
- **Service-Specific Recovery Guarantees:**
  - `search-service`: `AckMode.RECORD`, synchronous DLT `.get()`, ES pause/probe + `ensureIndexAndAliasReady()` recovery, and zero-downtime reindex dual-write safety.
  - `payment-service`: Split-transaction isolation (zero DB locks held during gateway HTTP calls; `UNKNOWN` commits offset and hands off to `PaymentReconciliationService`).
  - `inventory-service`: Single-transaction JDBC `Savepoint` rollback on multi-SKU `OUT_OF_STOCK` while atomically committing `processed_message` + `InventoryReservationFailed`.
  - `outbox-starter`: `FOR UPDATE SKIP LOCKED`, `acks=all`, `enable.idempotence=true`, stable `eventId`, and post-commit metrics.
