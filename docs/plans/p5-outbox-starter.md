# Phase 5 — Reusable Transactional Outbox Starter (`p5-outbox-starter`)

> **Status:** Completed — `outbox-starter` extracted and integrated into `catalog-service` (all existing catalog tests unchanged and green) and `order-service` (`order.events.v1`), verified via full-reactor `./mvnw verify`.  
> **Depends On:** `catalog-service` verified outbox (Phase 1) and `order-service` atomic `outbox_event` persistence ([p5-order-api.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p5-order-api.md), Completed).  
> **Goal:** Extract reusable outbox relay infrastructure into a new Maven module (`outbox-starter`) using Spring Boot auto-configuration so `catalog-service`, `order-service`, and future services (`payment-service`, `inventory-service`) share battle-tested `SKIP LOCKED` batching, Kafka publishing, retry handling, and post-commit metrics without duplicating relay plumbing or sharing business logic/databases.

---

## 1. Why a Spring Boot Auto-Configuration Starter?

1. **Zero Copy-Paste Relay Plumbing Across Services:** `catalog-service` already proved `FOR UPDATE SKIP LOCKED` claiming, transaction-deadline headroom, synchronous `acks=all` Kafka publishing, and post-commit Micrometer counters. Copying those 5 classes into `order-service` (and later `payment-service`) would drift over time and multiply bug-fix effort.
2. **Strict Service Isolation Preserved:** `outbox-starter` contains **zero** domain entities, **zero** Flyway migrations, and **zero** business event types. Each service continues to own its PostgreSQL database, `V1` Flyway `outbox_event` table, and atomic event writes; the starter only reads/updates the consuming service's own `outbox_event` table via that service's own `DataSource`/`JdbcTemplate` and `PlatformTransactionManager`.
3. **100% Backward Compatibility for `catalog-service`:** Existing `catalog-service` event contracts (`catalog.product.v1`), Kafka headers (`eventId`, `eventType`, `aggregateId`, `schemaVersion`, `source`), YAML properties (`flashcart.outbox.*`), metrics (`catalog_outbox_*`), and **all existing catalog unit/integration tests remain unchanged and green**, while both `catalog-service` and `order-service` also expose the standardized `outbox_pending_events` gauge.

---

## 2. Starter Architecture (`com.flashcart:outbox-starter`)

Auto-configuration registered in `META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports`:

| Component | Responsibility | Override / Compatibility |
| :--- | :--- | :--- |
| `OutboxRecord` | Immutable Java `record` (`id`, `aggregateType`, `aggregateId`, `eventType`, `payload`, `createdAt`) | Schema-aligned with every service's `outbox_event` table |
| `OutboxStore` + `JdbcOutboxStore` | `claimUnpublishedBatch(batchSize)` (`FOR UPDATE SKIP LOCKED`), `markPublished(id, now)`, `countPending()`, `findOldestPendingCreatedAt()` | Auto-configured via `@ConditionalOnMissingBean` on the service's own `JdbcTemplate` |
| `OutboxRelayProperties` | `@ConfigurationProperties(prefix = "flashcart.outbox")`: `relay` (`enabled`, `pollIntervalMs`, `initialDelayMs`, `batchSize`, `sendTimeoutMs`, `transactionTimeoutSeconds`), `topic` (`name`, `partitions`, `replicas`, `autoCreate`), `topics` (per-eventType / per-aggregateType map), `source`, `schemaVersion`, `metrics.prefix` | 100% compatible with existing `catalog-service` `application.yml` |
| `OutboxTopicResolver` | Resolves Kafka topic per `OutboxRecord` (`topics[eventType]` -> `topics[aggregateType]` -> `topic.name`) | `@ConditionalOnMissingBean` allows custom service routing |
| `OutboxHeaderCustomizer` | Attaches standard UTF-8 Kafka headers (`eventId`, `eventType`, `aggregateId`, `schemaVersion`, `source`) | `@ConditionalOnMissingBean` allows service-specific headers |
| `OutboxRelayMetrics` | Registers standardized **`outbox_pending_events`** (`outbox.pending.events`) + `outbox.oldest.pending.age.seconds` gauges, plus post-commit `published` and immediate `publish.failed` counters under configurable prefix | Post-commit via `TransactionSynchronizationManager.afterCommit()` |
| `OutboxRelayProcessor` | Runs bounded `TransactionTemplate` batch with `COMMIT_HEADROOM_SECONDS = 2L`, publishes synchronously to `KafkaTemplate<String, String>` keyed by `aggregateId`, marks published only after broker ack, breaks on failure/timeout/interrupt so remaining rows stay pending for retry | Reused directly by `order-service` and delegated to by `catalog-service` |
| `OutboxRelayPollingScheduler` | `@Scheduled(fixedDelayString = "${flashcart.outbox.relay.poll-interval-ms:1000}", initialDelayString = "${flashcart.outbox.relay.initial-delay-ms:1000}")` | Conditional on `flashcart.outbox.relay.enabled=true` and `@ConditionalOnMissingBean` |
| `OutboxAutoConfiguration` | Wires all starter beans, optional `NewTopic` auto-creation (`flashcart.outbox.topic.auto-create=true`), and conditional `@EnableScheduling` | Activates automatically when `JdbcTemplate` + `KafkaTemplate` are present |

---

## 3. Complete File List (Added, Modified, Moved/Delegated)

### A. Root POM Modified (1)
1. **Modified:** `pom.xml` — add `<module>outbox-starter</module>` and manage `com.flashcart:outbox-starter` in `<dependencyManagement>`.

### B. New Module: `outbox-starter` (14 Added Files)
2. **Added:** `outbox-starter/pom.xml` — library JAR (no Spring Boot repackage), depending on `spring-boot-autoconfigure`, `spring-jdbc`, `spring-kafka`, `micrometer-core`, and test dependencies (`spring-boot-starter-test`, `spring-boot-testcontainers`, `testcontainers/postgresql`, `testcontainers/kafka`, `postgresql`, `flyway-core`, `flyway-database-postgresql`).
3. **Added:** `outbox-starter/src/main/resources/META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports`
4. **Added:** `outbox-starter/src/main/java/com/flashcart/outbox/OutboxRecord.java`
5. **Added:** `outbox-starter/src/main/java/com/flashcart/outbox/OutboxStore.java`
6. **Added:** `outbox-starter/src/main/java/com/flashcart/outbox/JdbcOutboxStore.java`
7. **Added:** `outbox-starter/src/main/java/com/flashcart/outbox/OutboxRelayProperties.java`
8. **Added:** `outbox-starter/src/main/java/com/flashcart/outbox/OutboxTopicResolver.java`
9. **Added:** `outbox-starter/src/main/java/com/flashcart/outbox/OutboxHeaderCustomizer.java`
10. **Added:** `outbox-starter/src/main/java/com/flashcart/outbox/OutboxRelayMetrics.java`
11. **Added:** `outbox-starter/src/main/java/com/flashcart/outbox/OutboxRelayProcessor.java`
12. **Added:** `outbox-starter/src/main/java/com/flashcart/outbox/OutboxRelayPollingScheduler.java`
13. **Added:** `outbox-starter/src/main/java/com/flashcart/outbox/OutboxAutoConfiguration.java`
14. **Added (Tests):** `outbox-starter/src/test/java/com/flashcart/outbox/OutboxAutoConfigurationTest.java` — `ApplicationContextRunner` tests verifying bean auto-configuration, `relay.enabled=false` toggle, custom `OutboxTopicResolver` / `OutboxStore` overrides, topic mapping (`eventType` -> `aggregateType` -> default), and `outbox_pending_events` gauge registration.
15. **Added (Tests):** `outbox-starter/src/test/java/com/flashcart/outbox/OutboxRelayProcessorTest.java` — unit tests covering batch publishing, Kafka headers, timeout/execution/interrupt failure recovery (stopping batch & leaving remaining pending), and post-commit vs. rolled-back metric guarantees.

### C. `catalog-service` Modified (4 Files — Zero Catalog Test Changes!)
16. **Modified:** `catalog-service/pom.xml` — add `com.flashcart:outbox-starter` dependency.
17. **Modified:** `catalog-service/src/main/java/com/flashcart/catalog/outbox/OutboxRelayBatchProcessor.java` — refactored to delegate batch publishing, headers, timeout budget, and failure handling to `outbox-starter`'s `OutboxRelayProcessor` while preserving its exact constructor and `publishNextBatch()` signature so **all existing catalog tests remain completely unchanged and green**.
18. **Modified:** `catalog-service/src/main/java/com/flashcart/catalog/outbox/OutboxMetrics.java` — preserves all `catalog.outbox.*` metrics AND registers the standardized `outbox.pending.events` (`outbox_pending_events`) gauge.
19. **Modified:** `catalog-service/src/main/java/com/flashcart/catalog/outbox/OutboxKafkaConfig.java` — marks catalog's `OutboxRelayScheduler` / `NewTopic` cleanly so `OutboxAutoConfiguration` does not register a duplicate scheduler or topic bean in `catalog-service`.
*(Note: `OutboxService.java`, `OutboxProperties.java`, `OutboxRelayScheduler.java`, `OutboxEventEntity.java`, `OutboxEventRepository.java`, and **100% of `catalog-service/src/test/...`** remain unchanged.)*

### D. `order-service` Modified / Added (4 Files)
20. **Modified:** `order-service/pom.xml` — add `com.flashcart:outbox-starter`, `spring-kafka`, and test dependency `org.testcontainers:kafka`.
21. **Modified:** `order-service/src/main/resources/application.yml` — add `spring.kafka.*` producer settings (`acks: all`, `enable.idempotence: true`) and `flashcart.outbox.*` (`topic.name: order.events.v1`, `source: order-service`, `metrics.prefix: order.outbox`, `relay.*`).
22. **Modified:** `order-service/src/test/java/com/flashcart/order/OrderApiIntegrationTest.java` & `OrderServiceApplicationTests.java` — set `flashcart.outbox.relay.enabled=false` and `flashcart.outbox.topic.auto-create=false` on non-Kafka tests so existing fast tests remain deterministic without needing a Kafka container.
23. **Added (Test):** `order-service/src/test/java/com/flashcart/order/OrderOutboxIntegrationTest.java` — PostgreSQL + Kafka Testcontainers + WireMock test verifying:
    - `POST /orders` records `OrderCreated` in `order_db.outbox_event`, `outbox_pending_events` reflects pending count, `OutboxRelayProcessor.publishNextBatch()` publishes to `order.events.v1` with stable `eventId` and headers (`eventId`, `eventType=OrderCreated`, `aggregateId=orderId`, `schemaVersion=1`, `source=order-service`), marks `published_at`, decrements `outbox_pending_events` to `0`, and increments post-commit metrics.
    - Kafka outage / failure recovery: failed publish leaves `published_at IS NULL` and `outbox_pending_events == 1`; subsequent retry after recovery delivers the exact same `eventId` (at-least-once delivery with stable event ID).

### E. Documentation Updated (2 Files)
24. **Modified:** `docs/metrics.md` — document `outbox_pending_events` and `order_outbox_*` metrics alongside existing `catalog_outbox_*` compatibility metrics.
25. **Modified:** `docs/plans/p5-outbox-starter.md` — mark `Completed` with actual verification results.

---

## 4. Verification Plan (Progressive Testing Policy)
1. **During implementation:** Compile and run focused tests in `outbox-starter` (`OutboxAutoConfigurationTest`, `OutboxRelayProcessorTest`).
2. **Service verification:**
   - Run `./mvnw -pl catalog-service -am verify` — confirm **all existing catalog tests pass unchanged**.
   - Run `./mvnw -pl order-service -am verify` — confirm all existing order tests + new `OrderOutboxIntegrationTest` pass.
3. **Checkpoint verification:** Because root `pom.xml` adds a new module (`outbox-starter`), run `./mvnw -pl outbox-starter,catalog-service,order-service -am verify` (or confirm whether full-reactor verify is desired at Phase 5 closure).
