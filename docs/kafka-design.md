# FlashCart — Kafka Architecture, Ordering & Reliability Design (`docs/kafka-design.md`)

> **Status:** Approved & Finalized (Phase 8).  
> **Scope:** Authoritative architectural reference for FlashCart's Kafka messaging layer across `catalog-service`, `search-service`, `inventory-service`, `order-service`, `payment-service`, `outbox-starter`, and `messaging-starter`.  
> **Evidence Basis:** All topology, configuration, class references, and test outcomes below are taken directly from the FlashCart codebase and verified runs. Capacity projections for 10x traffic are explicitly labeled as **Estimates**.

---

## 1. Topics, Partitions, Replication, Retention & Consumer Groups

### 1.1 Local Broker Configuration (`infra/docker-compose.yml`)
- **Engine:** `apache/kafka:3.9.2` in combined KRaft mode (`KAFKA_PROCESS_ROLES: broker,controller`, `KAFKA_NODE_ID: 1`, `mem_limit: 1024m`, `KAFKA_HEAP_OPTS: "-Xms256m -Xmx512m"`).
- **Listeners:** `INTERNAL://kafka:9092` (Docker network), `CONTROLLER://0.0.0.0:9093`, `EXTERNAL://127.0.0.1:9094` (host).
- **Durability Defaults (Local Dev):** `KAFKA_DEFAULT_REPLICATION_FACTOR=1`, `KAFKA_MIN_INSYNC_REPLICAS=1`, `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1`, `KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0`.
- **Retention:** No per-topic `retention.ms` override is set in `NewTopic` beans, so all topics inherit Apache Kafka's default **`log.retention.hours=168` (7 days)** with `cleanup.policy=delete`. (`__consumer_offsets` uses `cleanup.policy=compact`, 50 partitions.)

### 1.2 Topic Inventory (Verified Against `flashcart-kafka-1` & `NewTopic` Beans)

| Topic | Producer(s) | Consumer Group(s) | Partitions | RF (Local) | Retention (Local) | Partition Key | Declared In |
| :--- | :--- | :--- | :---: | :---: | :---: | :--- | :--- |
| `catalog.product.v1` | `catalog-service` (outbox) | `search-service-indexer-v1` | `3` | `1` | 7 days (default) | `productId` | `OutboxKafkaConfig` |
| `catalog.product.v1.dlt` | `search-service` (poison DLT) | Operator / `DltRecordReader` (group-less) | `3` | `1` | 7 days (default) | `productId` | `SearchKafkaConfig` |
| `inventory.commands.v1` | `order-service` (outbox) | `inventory-saga-consumer` | `3` | `1` | 7 days (default) | `orderId` | `OrderSagaKafkaConfig`, `InventoryKafkaConsumerConfig` |
| `inventory.commands.v1.DLT` | `inventory-service` (poison DLT) | Operator / `DltRecordReader` (group-less) | `3` | `1` | 7 days (default) | `orderId` | `InventoryKafkaConsumerConfig` |
| `inventory.events.v1` | `inventory-service` (outbox) | `order-saga-orchestrator` | `3` | `1` | 7 days (default) | `orderId` | `InventoryKafkaConsumerConfig`, `OrderSagaKafkaConfig` |
| `payment.commands.v1` | `order-service` (outbox) | `payment-saga-consumer` | `3` | `1` | 7 days (default) | `orderId` | `OrderSagaKafkaConfig`, `PaymentKafkaConsumerConfig` |
| `payment.commands.v1.DLT` | `payment-service` (poison DLT) | Operator / `DltRecordReader` (group-less) | `3` | `1` | 7 days (default) | `orderId` | `PaymentKafkaConsumerConfig` |
| `payment.events.v1` | `payment-service` (outbox) | `order-saga-orchestrator` | `3` | `1` | 7 days (default) | `orderId` | `PaymentKafkaConsumerConfig`, `OrderSagaKafkaConfig` |
| `order.events.v1` | `order-service` (outbox) | *(Public lifecycle stream; no internal consumer yet)* | `3` | `1` | 7 days (default) | `orderId` | `OrderSagaKafkaConfig` |
| `order.saga.replies.v1.DLT` | `order-service` (poison DLT) | Operator / `DltRecordReader` (group-less) | `3` | `1` | 7 days (default) | `orderId` | `OrderSagaKafkaConfig` |

### 1.3 Consumer Group Inventory (All `AckMode.RECORD`, `enable-auto-commit=false`, `auto-offset-reset=earliest`)

| Consumer Group | Service | Listener ID (`idIsGroup=false`) | Subscribed Topic(s) | Measured Local Offsets (`flashcart-kafka-1`) |
| :--- | :--- | :--- | :--- | :--- |
| `search-service-indexer-v1` | `search-service` | `catalogProductIndexer` | `catalog.product.v1` | `10,000` committed (`P0=3322`, `P1=3318`, `P2=3360`, `LAG=0`) |
| `inventory-saga-consumer` | `inventory-service` | `inventorySagaCommands` | `inventory.commands.v1` | `6` committed (`LAG=0`) |
| `payment-saga-consumer` | `payment-service` | `paymentSagaCommands` | `payment.commands.v1` | `5` committed (`LAG=0`) |
| `order-saga-orchestrator` | `order-service` | `orderSagaReplies` | `inventory.events.v1`, `payment.events.v1` | `11` committed (`LAG=0`) |

---

## 2. Why `productId` and `orderId` Are Used as Message Keys

Every outbox producer sets the Kafka record key to `event.aggregateId().toString()` in [OutboxRelayProcessor.java](file:///Users/arya/Desktop/FlashKart/outbox-starter/src/main/java/com/flashcart/outbox/OutboxRelayProcessor.java) (`buildRecord`):

- **`productId` on `catalog.product.v1`:** Ensures all lifecycle mutations (`ProductCreated`, `ProductUpdated`, `ProductDeactivated`) for the same product hash to the exact same partition via Kafka's default murmur2 partitioner. **Measured distribution:** Across 10,000 seeded UUIDs on `catalog.product.v1`, partition counts were **`3,322` / `3,318` / `3,360`** (~33.3% each, `< 0.7%` skew).
- **`orderId` on all four Saga topics & `order.events.v1`:** Ensures all commands for a single checkout (`ReserveInventory` -> `ConfirmInventory` or `ReleaseInventory` on `inventory.commands.v1`; `ChargePayment` -> `RefundPayment` on `payment.commands.v1`) land in one partition and are processed sequentially for that order, avoiding unnecessary intra-order races between forward steps and compensations.
- **Why not `sku` as the key on `inventory.commands.v1`?** An order can contain multiple SKUs (multi-item checkout), so keying by `sku` is impossible for an order-level command. Instead, cross-order contention on a hot SKU is serialized inside `inventory_db` via deterministic sorted-SKU locking and atomic conditional `UPDATE` (`InventoryService` / `InventoryJdbcRepository`).

---

## 3. Per-Partition Ordering vs. Cross-Topic Ordering

1. **Guaranteed — Per-Partition Ordering Within One Topic:** With `enable.idempotence=true` and `max.in.flight.requests.per.connection=5` (enforced by [MessagingAutoConfiguration.java](file:///Users/arya/Desktop/FlashKart/messaging-starter/src/main/java/com/flashcart/messaging/MessagingAutoConfiguration.java) and service `application.yml`), Kafka guarantees that records produced for the same key on the same topic are appended and consumed in producer sequence order within that partition.
2. **NOT Guaranteed — Cross-Topic Ordering:** `order-service`'s `OrderSagaReplyConsumer` subscribes to **two** topics (`inventory.events.v1` and `payment.events.v1`). Even though both topics are keyed by `orderId`, Kafka provides **zero ordering guarantee across distinct topics or partitions**:
   - Example: `InventoryReservationExpired` (from `inventory.events.v1`) can arrive *before*, *concurrently with*, or *after* `PaymentCaptured` (from `payment.events.v1`) while payment is reconciling from `UNKNOWN`.
   - **How FlashCart handles it:** `SagaOrchestrator` never assumes cross-topic arrival order. It persists `inventory_expired = true` on `saga_state`, validates `expected_reply_type` + `operation_key` on every reply, and triggers `RefundPayment` whether `InventoryReservationExpired` arrives before `PaymentCaptured` or `ConfirmInventory` later fails with `RESERVATION_EXPIRED` (verified by `SagaOrchestratorIntegrationTest.handlesExpiryDuringUncertainPaymentAndLateCaptureRefundCompensation`).

---

## 4. Rebalances, Duplicate Delivery, Producer Retries & DLT Replay Ordering

### 4.1 Producer Retries & Outbox At-Least-Once Semantics
- **In-broker deduplication:** `acks=all`, `enable.idempotence=true`, `retries=3`, `delivery.timeout.ms=10000`, `request.timeout.ms=5000`, `max.block.ms=5000`, and `max.in.flight.requests.per.connection=5` prevent duplicate appends during transient broker network retries.
- **Cross-crash at-least-once:** `OutboxRelayProcessor` claims batches with `SELECT ... FOR UPDATE SKIP LOCKED`, waits synchronously on `kafkaTemplate.send(record).get(...)`, and marks `published_at` inside the batch DB transaction. If a JVM crashes *after* broker ack but *before* PostgreSQL `COMMIT`, the same row is re-published on restart with the **same stable `eventId` (`messageId`)** (verified by `OrderOutboxIntegrationTest.failureLeavesEventPendingAndRecoveryPublishesSameStableEventId`).

### 4.2 Consumer Rebalances & Outage Pause/Resume
- All consumers use `AckMode.RECORD` and `enable-auto-commit=false`. If a rebalance or crash occurs *after* DB commit / ES index write but *before* the Kafka offset commit reaches `__consumer_offsets`, the newly assigned consumer re-receives the same record (`at-least-once`).
- During prolonged downstream outages (PostgreSQL or Elasticsearch unavailable past `1s -> 2s -> 4s` retries), `ConsumerOutageRecoveryCoordinator` pauses the container by listener ID (`inventorySagaCommands`, `orderSagaReplies`, `paymentSagaCommands`, `catalogProductIndexer`) **without** committing the offset and **without** sending healthy records to DLT. The paused container keeps polling/heartbeating within `max.poll.interval.ms` (`300s`) so it avoids unnecessary rebalance storms, then replays the uncommitted offset once `ConsumerHealthProbe` reports healthy (verified by `MessagingKafkaReliabilityIntegrationTest` and `SearchOutageRecoveryIntegrationTest`).

### 4.3 DLT Replay Ordering Implications
- Replaying a record from `*.DLT` via `POST /admin/dlt/replay` ([DltReplayService.java](file:///Users/arya/Desktop/FlashKart/order-service/src/main/java/com/flashcart/order/dlt/DltReplayService.java)) appends that historical message to the **tail** of the target topic—meaning **newer events for the same key may have already been processed**.
- `DltRecordReader` reads the DLT via a group-less `KafkaConsumer.assign()` + `seek()`, preserving original `key`, payload, `messageId`, and correlation headers while stripping prior diagnostic headers and adding a bounded `replay-count` header (capped at `maxReplayCount = 5`).
- Because replayed records arrive out of original chronological order, **downstream idempotency and state-version guards are mandatory**, not optional.

---

## 5. How External Versioning & Transactional Inboxes Prevent Duplicate Effects

| Service | Mechanism | What Happens on Duplicate, Rebalanced, or Late DLT-Replayed Message | Automated Evidence |
| :--- | :--- | :--- | :--- |
| **`search-service`** | **Elasticsearch External Versioning:** Doc ID = `productId`, `version = aggregateVersion + 1`, `versionType = external` (`ProductEventProcessor`, `ProductIndexWriter`). | Equal or lower `aggregateVersion` (duplicate or stale DLT replay) receives ES `409 VersionConflict`, treated as idempotent no-op (`outcome=conflict`); newer `INACTIVE` tombstone cannot be overwritten by stale `ACTIVE` events. | `SearchIndexerIntegrationTest` (`6/6`), `SearchOutageRecoveryIntegrationTest` (`2/2`), `ReindexIntegrationTest` (`2/2`) |
| **`inventory-service`** | **Transactional Inbox (`processed_message` PK `message_id`) + Order-Level `reservation_order`:** Single ACID tx with JDBC `Savepoint` for multi-SKU `OUT_OF_STOCK`. | Duplicate `messageId` replays the original `reply_event_id` without re-deducting stock; late `ReleaseInventory` on an already `RELEASED`/`EXPIRED` order is a safe no-op. | `InventorySagaParticipantIntegrationTest` (`3/3`, including 10 concurrent duplicates) |
| **`payment-service`** | **Durable Inbox (`payment_command_inbox` PK `message_id`) + `payment(order_id UNIQUE)` + Stable Gateway Keys (`charge:{orderId}`, `refund:{orderId}`):** Split transactions (zero DB locks during HTTP call). | Completed duplicate replays original reply; crashed `IN_PROGRESS` resumes safely; concurrent/replayed charges produce **exact `1` financial charge** in `sim_gateway_charge`. | `PaymentSagaParticipantIntegrationTest` (`2/2`), `PaymentProcessingIntegrationTest` (50 concurrent charges -> `1` charge), Live E2E Scenario B |
| **`order-service`** | **Transactional Inbox (`saga_inbox` PK `message_id`) + `saga_state` `FOR UPDATE` + Expected Reply/Operation Validation:** | Duplicate `messageId` is ignored inside the same tx (`0` extra transitions, `0` extra `outbox_event` rows); stale replies for already-advanced steps are ignored; late `PaymentCaptured` on a `FAILED` order defensively emits `RefundPayment`. | `SagaOrchestratorIntegrationTest` (`4/4`), `SagaFailureRecoveryIntegrationTest` (`3/3`), `DltReplayIntegrationTest` (`1/1`: repeated DLT replay -> `saga_inbox=1`, `ChargePayment=1`) |

---

## 6. Consumer Concurrency, Hot Keys, Lag & 10x Traffic Capacity Plan

### 6.1 Measured Local Baseline
- **Current concurrency:** `1` consumer thread per listener container (`ConcurrentKafkaListenerContainerFactory` default `concurrency=1`), `3` partitions per topic.
- **Measured catalog catch-up:** `search-service` indexed `10,000` seeded products (`catalog.product.v1`) and `10,001` reindex backfill documents cleanly with `LAG=0` and `0` failed concurrent search requests during alias cutover.
- **Measured live Saga E2E latency:** Full 4-service checkout (`POST /orders` -> `ReserveInventory` -> `ChargePayment` -> `ConfirmInventory` -> `CONFIRMED`) completed in **`~1.7s`** locally with `OUTBOX_POLL_INTERVAL_MS=500`.
- **Measured inventory hot-SKU contention (`docs/benchmarks/inventory-locking.md`):** Single-SKU conditional `UPDATE` sustained 500 concurrent orders with zero oversells (`50` successes on stock `50`, `1` success on stock `1` across 20 repetitions).

### 6.2 Hot Keys, Lag Observability & 10x Traffic Estimates *(Estimates)*

> **Note:** The numbers below are **engineering estimates** for planning a 10x production scale-up, not measured load-test numbers.

| Bottleneck / Dimension | Current Local Setting | Estimated 10x Traffic Action *(Estimate)* | Operational Metric to Watch |
| :--- | :--- | :--- | :--- |
| **Partition Count & Consumer Concurrency** | `3` partitions, `1` consumer instance (`concurrency=1`) | Increase partitions to **`12–24`** on high-volume topics (`inventory.commands.v1`, `payment.commands.v1`, `inventory.events.v1`, `payment.events.v1`, `catalog.product.v1`) and scale to `3–6` pods × `2–4` listener threads (keeping `total threads <= partitions`). *(Estimate)* | `kafka_consumer_fetch_manager_records_lag_max`, `messaging_consumer_lag_seconds` |
| **Hot Keys (Flash-Sale SKU)** | Keyed by `orderId` (commands spread evenly across partitions); contention converges on `inventory_db.stock_item(sku)`. | Kafka partitions do **not** bottleneck on a hot SKU because `orderId` hashes uniformly; tune `inventory_db` HikariCP pool size and keep transactions short (conditional `UPDATE` already avoids long row locks). For `catalog.product.v1`, rapid edits to one `productId` serialize in one partition—batch/debounce catalog updates if a single SKU is edited `> 100/s`. *(Estimate)* | `inventory_reservation_duration_seconds`, `messaging_consumer_duration_seconds` |
| **Payment Gateway Latency Head-of-Line Blocking** | `payment-service` calls gateway synchronously (`2s` read timeout, `1` consumer thread). | At `1` thread with `200ms` avg gateway latency, max throughput is ~`5` payments/sec per thread. For 10x traffic (e.g., `100–200` orders/sec), increase `payment.commands.v1` partitions to `24+` and run `6+` pods × `4` threads (`24` concurrent consumers -> ~`120` payments/sec at `200ms` avg). *(Estimate)* | `messaging_consumer_duration_seconds{topic="payment.commands.v1"}`, `payment_unknown_pending` |
| **Outbox Relay Throughput** | `poll-interval-ms=1000`, `batch-size=50` (~`50` events/sec/instance). | Lower `poll-interval-ms` to `200–250ms`, increase `batch-size` to `200`, and run `2–4` instances per service (disjoint `SKIP LOCKED` batches already verified). *(Estimate)* | `outbox_pending_events`, `outbox_oldest_pending_age_seconds` |
| **DLT & Outage Alerting** | Manual inspection via `/admin/dlt/replays` or `tools/dlt-replay.sh`. | Page on `increase(messaging_consumer_dlt_total[5m]) > 0`, `increase(messaging_consumer_outage_pauses_total[5m]) > 0`, and `increase(saga_manual_intervention_total[5m]) > 0`. | `messaging_consumer_dlt_total`, `messaging_consumer_outage_pauses_total` |

---

## 7. Local Single-Broker Limitations vs. Production Durability Requirements

| Requirement | Local Docker Compose (`infra/docker-compose.yml`) | Production Requirement | Why It Matters |
| :--- | :--- | :--- | :--- |
| **Brokers & Controllers** | `1` combined KRaft node (`KAFKA_NODE_ID=1`) | Minimum **`3` brokers across 3 AZs** + `3` dedicated KRaft controllers | Local node is a single point of failure; any broker restart causes total Kafka unavailability. |
| **Replication & `min.insync.replicas`** | `RF=1`, `min.insync.replicas=1` | **`RF=3`, `min.insync.replicas=2`** paired with producer `acks=all` | With `RF=1`, `acks=all` only confirms a write to one disk—losing that volume loses acknowledged events. `RF=3` + `min.insync.replicas=2` survives 1 broker loss with zero data loss. |
| **Internal Topics (`__consumer_offsets`)** | `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1` | `RF=3`, `min.insync.replicas=2` | Losing `__consumer_offsets` resets all consumer groups to `earliest`, triggering mass replays. |
| **Unclean Leader Election** | Default (`false` in Kafka 3.9) | Explicitly **`unclean.leader.election.enable=false`** | Prevents an out-of-sync replica from becoming leader and silently truncating committed Saga messages. |
| **Topic Auto-Creation** | `auto-create=true` (`NewTopic` beans create `3` partitions, `RF=1`) | Disable broker auto-creation; manage topics declaratively via IaC/GitOps (Terraform/Strimzi) | Prevents accidental 1-replica topics or wrong partition counts in production. |
| **Retention & DLT Policy** | Default `7 days` (`168h`) for all topics including `*.DLT` | Business topics: `7–14 days`; **`*.DLT` topics: `30+ days`** (or archived to object storage) | Prevents poison messages from expiring before operators investigate and run `tools/dlt-replay.sh`. |
| **Transport & Auth Security** | `PLAINTEXT` on `127.0.0.1:9094`, no ACLs | **TLS in transit + SASL/SCRAM or mTLS + per-service Kafka ACLs** | Prevents unauthorized services from publishing directly to `payment.commands.v1` or reading `*.DLT`. |

### 7.1 Explicit Production Durability vs. Availability / Latency Trade-Offs
- **`acks=all` + `min.insync.replicas=2` (`RF=3`):** Adds cross-AZ replication round-trip latency (~`1–5ms` per batch) and rejects writes (`NotEnoughReplicasException`) if `>= 2` brokers fail simultaneously—explicitly choosing **zero silent data loss** over availability during a multi-AZ outage (outbox rows remain safely pending in PostgreSQL until ISR recovers).
- **Synchronous DLT Confirmation & Outage Pause:** Blocking on `.get(5s)` for poison messages and pausing containers on prolonged DB/ES outages prioritizes **zero silent message drops** over keeping partition lag low during downstream incidents.
- **Non-Destructive DLT Replay:** Leaving DLT records intact guarantees full auditability and repeatable dry-runs, trading off slightly higher DLT disk retention (`30+ days`) for operational safety.
