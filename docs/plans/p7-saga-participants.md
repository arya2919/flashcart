# Phase 7 — Inventory & Payment Saga Participants (`p7-saga-participants`)

> **Status:** Completed — shared Saga contracts (`common`), `inventory-service` participant (`23/23` passed), and `payment-service` participant (`48/48` passed) verified via `./mvnw -pl common,inventory-service,payment-service -am verify` (`BUILD SUCCESS` in 1m 48s).  
> **Depends On:** [p7-saga-design.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p7-saga-design.md) (Approved), `outbox-starter`, `inventory-service` (Phase 4), and `payment-service` (Phase 6).  
> **Scope:** Versioned Saga command/reply contracts in `common`, `inventory-service` Kafka command consumer + atomic inbox/outbox reply publisher + expiry notifications, and `payment-service` Kafka command consumer + durable split-transaction command inbox + correlated reconciliation replies. **All existing REST APIs in both services remain 100% preserved. `order-service` orchestrator implementation is Prompt 7.3.**

---

## 1. Why Participant Inbox + Outbox Architecture Differs Between Inventory & Payment

1. **`inventory-service` (Single Local ACID Transaction with `SAVEPOINT`):** Every inventory operation (`ReserveInventory`, `ConfirmInventory`, `ReleaseInventory`) touches only `inventory_db` with zero external HTTP calls. Claiming `processed_message` (`ON CONFLICT (message_id) DO NOTHING`), executing the domain operation (inside a nested `SAVEPOINT` so business failures like `OUT_OF_STOCK` roll back partial multi-SKU stock updates without rolling back the inbox/reply!), and inserting the correlated reply into `outbox_event` all happen in **one PostgreSQL ACID transaction**.
2. **`payment-service` (Durable Command State + Split Transactions):** Because `payment-service` calls an external HTTP gateway (2s timeout), it must **never** hold a database transaction or `processed_message` lock across the gateway call. Instead, `payment_command_inbox` records durable `IN_PROGRESS` -> `WAITING_RECONCILIATION` / `COMPLETED` state across split transactions, reusing `PaymentService`'s existing `order_id UNIQUE` + stable `gateway_idempotency_key` (`charge:<orderId>`, `refund:<paymentId>`) and `PaymentReconciliationService` to emit correlated `SagaMessage` replies once `UNKNOWN` resolves.
3. **Stable Reply Identity on Duplicate Commands:** Both services persist `reply_event_id`, `reply_event_type`, and `reply_payload` on their inbox record. If a duplicate `messageId` arrives after completion, the participant replays the **exact original reply with its stable `reply_event_id`** rather than re-executing business side effects or inventing a new `messageId`.

---

## 2. Kafka Consumer, Offset & DLT Strategy (Both Participants)

- **Topics Consumed:**
  - `inventory-service`: `inventory.commands.v1` -> replies published via `outbox-starter` to `inventory.events.v1`.
  - `payment-service`: `payment.commands.v1` -> replies published via `outbox-starter` to `payment.events.v1`.
- **Offset Commit Semantics:** `enable-auto-commit: false`, `AckMode.RECORD` (synchronous processing per record; offset commits **only** after durable DB commit or DLT publication).
- **Retry & DLT Policy:** `DefaultErrorHandler` with `FixedBackOff(500ms, 3)` + `DeadLetterPublishingRecoverer` routing unrecoverable/poison messages (malformed JSON, unknown `messageType`, missing required fields) to `inventory.commands.v1.DLT` / `payment.commands.v1.DLT` (non-retryable `DeserializationException` / `IllegalArgumentException` sent immediately to DLT without wasting retries).

---

## 3. File List

### A. Shared Contracts in `common` (3 Added)
1. `common/src/main/java/com/flashcart/common/event/saga/SagaContract.java` — topic constants (`inventory.commands.v1`, `inventory.events.v1`, `payment.commands.v1`, `payment.events.v1`), DLT names, `SCHEMA_VERSION_V1 = 1`, and command/reply message type constants.
2. `common/src/main/java/com/flashcart/common/event/saga/SagaMessage.java` — versioned Java `record` (`messageId`, `orderId`, `correlationId`, `causationId`, `operationKey`, `messageType`, `schemaVersion`, `source`, `occurredAt`, `payload`).
3. `common/src/main/java/com/flashcart/common/event/saga/SagaPayloads.java` — typed Java `record` payloads for all commands (`ReserveInventoryCommand`, `ConfirmInventoryCommand`, `ReleaseInventoryCommand`, `ChargePaymentCommand`, `RefundPaymentCommand`), replies (`InventoryReservedReply`, `InventoryReservationFailedReply`, `InventoryConfirmedReply`, `InventoryConfirmFailedReply`, `InventoryReleasedReply`, `InventoryReleaseFailedReply`, `PaymentCapturedReply`, `PaymentDeclinedReply`, `PaymentRefundedReply`, `PaymentRefundFailedReply`), and `InventoryReservationExpiredEvent`.

### B. `inventory-service` Saga Participant (9 Added / Modified)
4. **Modified:** `inventory-service/pom.xml` — add `com.flashcart:outbox-starter`, `org.springframework.kafka:spring-kafka`, and test dependency `org.testcontainers:kafka`.
5. **Modified:** `inventory-service/src/main/resources/application.yml` — add `spring.kafka.*` (producer `acks=all`, consumer `enable-auto-commit=false`, `group-id=inventory-saga-consumer`) and `flashcart.outbox.*` (`topic.name=inventory.events.v1`, `source=inventory-service`, `metrics.prefix=inventory.outbox`), plus `flashcart.inventory.saga.enabled` toggle.
6. **Added:** `inventory-service/src/main/resources/db/migration/V2__init_inventory_saga_outbox.sql` — creates `processed_message` and `outbox_event` (`outbox-starter` compatible).
7. **Added:** `inventory-service/src/main/java/com/flashcart/inventory/domain/ProcessedMessageEntity.java` & `OutboxEventEntity.java` — JPA schema-validation entities (`ddl-auto: validate`).
8. **Added:** `inventory-service/src/main/java/com/flashcart/inventory/saga/InventorySagaRepository.java` — JDBC operations for `processed_message` (`ON CONFLICT (message_id) DO NOTHING`) and `outbox_event`.
9. **Added:** `inventory-service/src/main/java/com/flashcart/inventory/saga/InventorySagaCommandHandler.java` — atomic `processed_message` + nested `SAVEPOINT` domain call (`InventoryService.reserve/confirm/release`) + correlated `SagaMessage` reply in `outbox_event`, duplicate replay with stable `reply_event_id`, and safe handling of late/reordered `ReleaseInventory` (`RESERVATION_NOT_FOUND` -> idempotent `InventoryReleased`, `RESERVATION_ALREADY_CONFIRMED` -> non-retryable `InventoryReleaseFailed`).
10. **Modified:** `inventory-service/src/main/java/com/flashcart/inventory/service/ReservationExpiryService.java` — emits `InventoryReservationExpired` (`SagaMessage`) into `outbox_event` atomically inside `expireNextBatch` for each expired order (preserves all existing expiry tests).
11. **Added:** `inventory-service/src/main/java/com/flashcart/inventory/saga/InventoryKafkaConsumerConfig.java` & `InventoryCommandConsumer.java` — `@KafkaListener` on `inventory.commands.v1` with `AckMode.RECORD`, 3 retries + DLT (`inventory.commands.v1.DLT`), conditional on `flashcart.inventory.saga.enabled=true`.
12. **Modified (Test toggles):** Existing `inventory-service` tests set `flashcart.outbox.relay.enabled=false`, `flashcart.outbox.topic.auto-create=false`, `flashcart.inventory.saga.enabled=false` so non-Kafka tests remain fast and isolated.
13. **Added (Tests):** `inventory-service/src/test/java/com/flashcart/inventory/InventorySagaParticipantIntegrationTest.java` — PostgreSQL + Kafka Testcontainers covering: `ReserveInventory` -> `InventoryReserved`, `OUT_OF_STOCK` -> `InventoryReservationFailed` (with rolled-back multi-SKU stock!), `ConfirmInventory` -> `InventoryConfirmed` / `InventoryConfirmFailed(RESERVATION_EXPIRED)`, `ReleaseInventory` compensation (including late/reordered no-op & retry), duplicate & concurrent delivery of the same `messageId` replaying exact stable `reply_event_id`, expiry emitting `InventoryReservationExpired`, and poison message routed to `inventory.commands.v1.DLT`.

### C. `payment-service` Saga Participant (7 Added / Modified)
14. **Modified:** `payment-service/src/main/resources/application.yml` — add consumer settings (`enable-auto-commit=false`, `group-id=payment-saga-consumer`) and `flashcart.payment.saga.enabled` toggle.
15. **Added:** `payment-service/src/main/resources/db/migration/V3__init_payment_saga_inbox.sql` — creates `payment_command_inbox` (`message_id PK`, `order_id`, `correlation_id`, `message_type`, `operation_key`, `status IN ('IN_PROGRESS','WAITING_RECONCILIATION','COMPLETED')`, `reply_event_id`, `reply_event_type`, `reply_payload JSONB`, timestamps).
16. **Added:** `payment-service/src/main/java/com/flashcart/payment/domain/PaymentCommandInboxEntity.java` — JPA schema-validation entity.
17. **Added:** `payment-service/src/main/java/com/flashcart/payment/saga/PaymentSagaInboxRepository.java` — JDBC operations for `payment_command_inbox`.
18. **Added:** `payment-service/src/main/java/com/flashcart/payment/saga/PaymentSagaCommandHandler.java` — split-transaction handler (`TxA` claim/resume -> `PaymentService.charge/refund` outside DB tx -> `TxB` persist `COMPLETED` + correlated `SagaMessage` reply in `outbox_event`, or `WAITING_RECONCILIATION` on `UNKNOWN`), duplicate replay with stable `reply_event_id`, and safe restart resume for unfinished `IN_PROGRESS` commands.
19. **Modified:** `payment-service/src/main/java/com/flashcart/payment/service/PaymentReconciliationService.java` — when resolving `UNKNOWN` / stale `INITIATED` payments or refunds, checks `payment_command_inbox` for any `WAITING_RECONCILIATION` command for that `orderId` and atomically completes it with correlated `SagaMessage` (`correlationId`, `causationId`, stable `reply_event_id`) in `outbox_event`!
20. **Added:** `payment-service/src/main/java/com/flashcart/payment/saga/PaymentKafkaConsumerConfig.java` & `PaymentCommandConsumer.java` — `@KafkaListener` on `payment.commands.v1` with `AckMode.RECORD`, 3 retries + DLT (`payment.commands.v1.DLT`), conditional on `flashcart.payment.saga.enabled=true`.
21. **Modified (Test toggles):** Existing `payment-service` tests set `flashcart.payment.saga.enabled=false` on non-Kafka tests.
22. **Added (Tests):** `payment-service/src/test/java/com/flashcart/payment/PaymentSagaParticipantIntegrationTest.java` — PostgreSQL + Kafka Testcontainers + live `/sim-gateway/**` covering: `ChargePayment` -> `PaymentCaptured` & `PaymentDeclined`, `CHARGE_BEFORE_TIMEOUT` -> `WAITING_RECONCILIATION` (zero premature decline!) -> reconciliation emits correlated `PaymentCaptured`, duplicate & concurrent command delivery replaying exact stable `reply_event_id` with **exact `1` financial charge**, restart recovery of an unfinished `IN_PROGRESS` command, `RefundPayment` compensation (including uncertain refund reconciliation -> `PaymentRefunded` + duplicate refund replay), and poison message routed to `payment.commands.v1.DLT`.

---

## 4. Verification Plan (Progressive Testing Policy)
1. **During implementation:** Compile `common`, `inventory-service`, and `payment-service`; run focused `InventorySagaParticipantIntegrationTest` and `PaymentSagaParticipantIntegrationTest`.
2. **At checkpoint completion:** Because `common` changes, run affected-module verification across `common`, `inventory-service`, and `payment-service` (`./mvnw -pl common,inventory-service,payment-service -am verify`), confirming all existing REST API, concurrency, expiry, gateway, and new Saga participant tests pass together.
