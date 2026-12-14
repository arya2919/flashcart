# Phase 8 — Reusable `messaging-starter` & Consumer Migration Plan (`p8-messaging-starter`)

> **Status:** Completed — `messaging-starter` implemented and all 4 Kafka consumer services (`inventory-service`, `order-service`, `payment-service`, `search-service`) incrementally migrated and verified.  
> **Depends On:** Approved [p8-kafka-audit.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p8-kafka-audit.md).  
> **Goal:** Create a reusable `com.flashcart:messaging-starter` Spring Boot auto-configuration module that standardizes safe Kafka consumer/producer behavior, retry/DLT handling, prolonged-outage pause/resume, transactional inbox helpers, and Micrometer observability, then incrementally migrate all four existing Kafka consumers (`inventory-service`, `order-service`, `payment-service`, `search-service`) without breaking contracts, topics, consumer groups, committed offsets, or `outbox-starter`.

---

## 1. Architecture & Design of `messaging-starter`

### 1.1 Configuration Properties (`FlashCartMessagingProperties`, prefix `flashcart.messaging`)
- `enabled` (default `true`)
- `retry`:
  - `maxRetries` (default `3`)
  - `initialIntervalMs` (default `1000`)
  - `multiplier` (default `2.0`)
  - `maxIntervalMs` (default `4000`) -> default backoff sequence **`1s, 2s, 4s`** (configurable per service/test).
- `dlt`:
  - `topic` (service-configured default DLT topic, e.g. `inventory.commands.v1.DLT` or `catalog.product.v1.dlt`)
  - `topicBySource` (optional map for multi-topic listeners)
  - `pinPartition` (default `true` for Saga `.DLT` parity; `false` configurable for `search-service`)
  - `sendTimeoutMs` (default `5000`)
- `outage`:
  - `enabled` (default `true`)
  - `probeIntervalMs` (default `5000`)
- `producer`:
  - `enforceSafeDefaults` (default `true`): enforces `acks=all`, `enable.idempotence=true`, `delivery.timeout.ms=10000`, `request.timeout.ms=5000`, `max.block.ms=5000`, `max.in.flight.requests.per.connection=5`, and validates non-null keys via `KeyedKafkaMessageSender` helper.

### 1.2 Core Components
1. **`NonRetryableMessageException`**: Base unchecked exception for poison/deserialization/schema-validation errors routed immediately to DLT without retries. `IllegalArgumentException`, `JsonProcessingException`, and Spring Kafka `DeserializationException` are also registered as non-retryable.
2. **`SynchronousDltPublisher`**:
   - Preserves original `key`, `value`, and all original Kafka headers.
   - Adds standardized diagnostic metadata headers (`dlt-original-topic`, `dlt-original-partition`, `dlt-original-offset`, `dlt-exception-class`, `dlt-exception-message`, `dlt-failed-at`) alongside Spring-compatible provenance.
   - Calls `kafkaTemplate.send(dltRecord).get(sendTimeoutMs, TimeUnit.MILLISECONDS)`.
   - On send failure/timeout/interruption, throws `DltPublicationException` so `DefaultErrorHandler` **never commits the source offset**.
3. **`ConsumerHealthProbe` (Extension Point) & `ConsumerOutageRecoveryCoordinator`**:
   - Pluggable `@FunctionalInterface` (`boolean isHealthy()` + optional `default void prepareBeforeResume() throws Exception {}`).
   - Default auto-configured `JdbcConsumerHealthProbe` (`SELECT 1`) when `JdbcTemplate` is present and no custom `ConsumerHealthProbe` bean is defined (protects `inventory-service`, `order-service`, and `payment-service` from PostgreSQL outages).
   - `search-service` registers its custom `ElasticsearchConsumerHealthProbe` checking `ElasticsearchHealthIndicator.isHealthy()` and calling `ElasticsearchIndexBootstrapper.ensureIndexAndAliasReady()` before resuming.
   - When transient retries (`1s, 2s, 4s`) are exhausted on a non-poison exception, the error handler **never routes healthy records to DLT** and **never commits the offset**; it pauses the listener container by deterministic listener ID, increments `messaging_consumer_outage_pauses_total`, and rethrows so the failed offset replays automatically upon resume.
4. **`MessagingKafkaFactoryBuilder` & `MessagingAutoConfiguration`**:
   - Auto-configures `AckMode.RECORD` (post-commit acknowledgement; `enable-auto-commit=false`), `DefaultErrorHandler` with `ExponentialBackOffWithMaxRetries` (`1s, 2s, 4s`), `RetryListener` for retry metrics, `setCommitRecovered(true)` (only reached after `SynchronousDltPublisher` succeeds), and `ProducerFactory` safe-default customizer (`acks=all`, `enable.idempotence=true`, bounded timeouts, `max.in.flight.requests.per.connection <= 5`).
   - Registers `KafkaClientMetrics` / Micrometer `ConsumerFactory` listener so native Kafka consumer lag metrics (`kafka_consumer_fetch_manager_records_lag_max`) are automatically exported to `/actuator/prometheus`.
5. **`TransactionalInboxHelper` (Reusable Extension Point)**:
   - Lightweight JDBC helper (`boolean tryRecordProcessed(String table, UUID messageId, String consumerName, Instant now)` / `Optional<String> findExistingOutcome(...)`) participating in the caller's active Spring transaction (`PROPAGATION_MANDATORY` / `REQUIRED`).
   - Supports direct reuse by simple transactional consumers while leaving `inventory-service`'s JDBC `Savepoint` rollback, `payment-service`'s split-transaction `payment_command_inbox` state machine, and `search-service`'s stateless ES external versioning completely intact via extension points.
6. **`MessagingMetrics` (Low-Cardinality Micrometer Instrumentation)**:
   - `messaging_consumer_records_total{topic, outcome}` (`processed`, `duplicate`, `dlt`, `error`)
   - `messaging_consumer_duration_seconds{topic}`
   - `messaging_consumer_retries_total{topic}`
   - `messaging_consumer_dlt_total{topic, dltTopic}` (incremented only after synchronous DLT send succeeds)
   - `messaging_consumer_outage_pauses_total{listener}`
   - `messaging_consumer_lag_seconds{topic}` (measured from record timestamp / `occurredAt` header)
   - Native Kafka client lag via `MicrometerConsumerListener` (`kafka_consumer_fetch_manager_records_lag_max`).

---

## 2. Incremental Service Migration Order (Zero Breaking Changes)

| Step | Module | Migration Scope | Preserved Invariants |
| :--- | :--- | :--- | :--- |
| **1** | `pom.xml`, `messaging-starter` | Create `com.flashcart:messaging-starter`, auto-configuration, `SynchronousDltPublisher`, `ConsumerOutageRecoveryCoordinator`, `TransactionalInboxHelper`, producer safe-defaults customizer, `MessagingMetrics`, and starter unit/Testcontainers tests. | Zero impact on existing modules or `outbox-starter`. |
| **2** | `inventory-service` | Add `messaging-starter` dependency; migrate `InventoryKafkaConsumerConfig` & `InventoryCommandConsumer` to `MessagingKafkaFactoryBuilder`, explicit listener ID `inventorySagaCommands`, `ConsumerRecord<String, String>`, PostgreSQL `JdbcConsumerHealthProbe`, and `MessagingMetrics`. | Group `inventory-saga-consumer`, topics `inventory.commands.v1` / `.DLT` / `inventory.events.v1`, `processed_message` + JDBC `Savepoint` atomicity, all 23 existing tests unchanged. |
| **3** | `order-service` | Add `messaging-starter` dependency; migrate `OrderSagaKafkaConfig` & `OrderSagaReplyConsumer` to `MessagingKafkaFactoryBuilder`, explicit listener ID `orderSagaReplies`, `ConsumerRecord<String, String>`, PostgreSQL `JdbcConsumerHealthProbe`, and `MessagingMetrics`. | Group `order-saga-orchestrator`, topics `inventory.events.v1` / `payment.events.v1` / `order.saga.replies.v1.DLT` / `order.events.v1`, `saga_inbox` + `FOR UPDATE` + watchdog, all 68 existing tests unchanged. |
| **4** | `payment-service` | Add `messaging-starter` dependency; migrate `PaymentKafkaConsumerConfig` & `PaymentCommandConsumer` to `MessagingKafkaFactoryBuilder`, explicit listener ID `paymentSagaCommands`, `ConsumerRecord<String, String>`, PostgreSQL `JdbcConsumerHealthProbe`, and `MessagingMetrics`. | Group `payment-saga-consumer`, topics `payment.commands.v1` / `.DLT` / `payment.events.v1`, split-transaction gateway isolation (`UNKNOWN` commits offset & reconciles), all 48 existing tests unchanged. |
| **5** | `search-service` | Add `messaging-starter` dependency; wire `SearchKafkaConfig` to `MessagingKafkaFactoryBuilder` + `ElasticsearchConsumerHealthProbe`, bridge `NonRetryableEventException extends NonRetryableMessageException`, and keep `ConsumerOutageRecoveryManager` delegating cleanly to `ConsumerOutageRecoveryCoordinator`. | Group `search-service-indexer-v1` (10,000 offsets), topics `catalog.product.v1` / `catalog.product.v1.dlt`, `catalogProductIndexer` ID, `aggregateVersion + 1` ES versioning, all `search_indexer_*` metrics, all 32 existing tests unchanged. |
| **6** | `docs/metrics.md`, `docs/plans/p8-messaging-starter.md` | Document new `messaging_consumer_*` metrics, PromQL queries, and mark plan `Completed`. | All existing metrics and docs preserved. |

---

## 3. Complete File List

### New Module: `messaging-starter/` (13 files)
1. `messaging-starter/pom.xml`
2. `messaging-starter/src/main/resources/META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports`
3. `messaging-starter/src/main/java/com/flashcart/messaging/FlashCartMessagingProperties.java`
4. `messaging-starter/src/main/java/com/flashcart/messaging/NonRetryableMessageException.java`
5. `messaging-starter/src/main/java/com/flashcart/messaging/DltPublicationException.java`
6. `messaging-starter/src/main/java/com/flashcart/messaging/ConsumerHealthProbe.java`
7. `messaging-starter/src/main/java/com/flashcart/messaging/JdbcConsumerHealthProbe.java`
8. `messaging-starter/src/main/java/com/flashcart/messaging/SynchronousDltPublisher.java`
9. `messaging-starter/src/main/java/com/flashcart/messaging/ConsumerOutageRecoveryCoordinator.java`
10. `messaging-starter/src/main/java/com/flashcart/messaging/MessagingMetrics.java`
11. `messaging-starter/src/main/java/com/flashcart/messaging/MessagingKafkaFactoryBuilder.java`
12. `messaging-starter/src/main/java/com/flashcart/messaging/TransactionalInboxHelper.java`
13. `messaging-starter/src/main/java/com/flashcart/messaging/MessagingAutoConfiguration.java`

### New Starter Tests (2 files)
14. `messaging-starter/src/test/java/com/flashcart/messaging/MessagingAutoConfigurationTest.java` (auto-config, producer safe defaults, backoff 1s/2s/4s, transactional inbox helper, metrics)
15. `messaging-starter/src/test/java/com/flashcart/messaging/MessagingKafkaReliabilityIntegrationTest.java` (Kafka Testcontainer: retries + backoff, immediate poison/deserialization DLT routing with preserved key/payload/metadata, DLT publish failure leaving source offset uncommitted, outage pause/resume recovery, Micrometer counters & lag metrics)

### Modified Files Across Existing Modules (14 files)
16. `pom.xml` (add `<module>messaging-starter</module>` + `<dependencyManagement>` entry)
17. `inventory-service/pom.xml`, `inventory-service/src/main/resources/application.yml`, `inventory-service/src/main/java/com/flashcart/inventory/saga/InventoryKafkaConsumerConfig.java`, `inventory-service/src/main/java/com/flashcart/inventory/saga/InventoryCommandConsumer.java`
18. `order-service/pom.xml`, `order-service/src/main/resources/application.yml`, `order-service/src/main/java/com/flashcart/order/saga/OrderSagaKafkaConfig.java`, `order-service/src/main/java/com/flashcart/order/saga/OrderSagaReplyConsumer.java`
19. `payment-service/pom.xml`, `payment-service/src/main/resources/application.yml`, `payment-service/src/main/java/com/flashcart/payment/saga/PaymentKafkaConsumerConfig.java`, `payment-service/src/main/java/com/flashcart/payment/saga/PaymentCommandConsumer.java`
20. `search-service/pom.xml`, `search-service/src/main/java/com/flashcart/search/consumer/NonRetryableEventException.java`, `search-service/src/main/java/com/flashcart/search/consumer/ConsumerOutageRecoveryManager.java`, `search-service/src/main/java/com/flashcart/search/config/SearchKafkaConfig.java`
21. `docs/metrics.md` & `docs/plans/p8-messaging-starter.md`

---

## 4. Verification Plan (Progressive Testing Policy)
1. **Starter focused tests:** `./mvnw -pl messaging-starter -am test`
2. **Incremental per-service verification during migration:**
   - `./mvnw -pl inventory-service -am test -Dtest=InventorySagaParticipantIntegrationTest`
   - `./mvnw -pl order-service -am test -Dtest=SagaOrchestratorIntegrationTest,SagaFailureRecoveryIntegrationTest`
   - `./mvnw -pl payment-service -am test -Dtest=PaymentSagaParticipantIntegrationTest`
   - `./mvnw -pl search-service -am test -Dtest=SearchIndexerIntegrationTest,SearchOutageRecoveryIntegrationTest`
3. **Final full-reactor verification (shared starter + parent `pom.xml` changed):** `./mvnw verify` across all 11 modules (`0` failures, all existing tests unchanged and green).
