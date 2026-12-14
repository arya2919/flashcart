# Phase 7 — Order Service Saga Orchestrator (`p7-saga-orchestrator`)

> **Status:** Completed — durable `SagaOrchestrator`, `SagaWatchdogService`, multi-topic `outbox-starter` command routing, `202 Accepted` `POST /orders`, and PostgreSQL/Kafka integration tests verified (`./mvnw -pl order-service -am verify`: 65/65 tests passed).  
> **Depends On:** [p7-saga-design.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p7-saga-design.md) (Approved), [p7-saga-participants.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p7-saga-participants.md) (Completed), and `outbox-starter`.  
> **Scope:** Durable `SagaOrchestrator`, `saga_state` + `saga_inbox` Flyway `V2` migration, multi-topic `outbox-starter` command routing, Kafka reply consumer (`inventory.events.v1` + `payment.events.v1`), multi-instance-safe `FOR UPDATE SKIP LOCKED` watchdog, `POST /orders` returning `202 Accepted` (preserving `200 OK` replay & `409` conflict semantics), Saga metrics, and comprehensive PostgreSQL + Kafka integration tests.  
> **Constraints:** Zero cross-service DB access, zero distributed locks, zero cross-service Kafka transactions.

---

## 1. Why Atomic `saga_state` + `saga_inbox` + Multi-Topic Outbox Guarantees Crash Safety

1. **Single Atomic Commit Per Step:** Every checkout initiation (`POST /orders`) and every participant reply (`InventoryReserved`, `PaymentCaptured`, `InventoryConfirmed`, etc.) executes in **one local PostgreSQL ACID transaction** in `order_db`:
   - `saga_inbox` (`ON CONFLICT (message_id) DO NOTHING`) deduplicates redelivered replies.
   - `orders` + `order_status_history` enforce domain-owned `OrderStatus` transitions.
   - `saga_state` advances `current_step`, `status`, `expected_reply`, `expected_operation_key`, and `step_deadline_at`.
   - `outbox_event` records the next command (`inventory.commands.v1` / `payment.commands.v1`) or terminal order event (`order.events.v1`), routed automatically by `outbox-starter`'s `flashcart.outbox.topics.*` map.
2. **Never Finalizing Failed Orders While Compensation Is Unresolved:** On `PaymentDeclined`, `orders` stays `PAYMENT_PENDING` while `saga_state` enters `COMPENSATING_INVENTORY` (`ReleaseInventory`); only after `InventoryReleased` arrives does `orders` transition to terminal `FAILED`. Likewise, on `InventoryConfirmFailed`, `orders` stays `PAID` during `COMPENSATING_PAYMENT` (`RefundPayment`) until `PaymentRefunded` confirms the refund. Exhausted or non-retryable compensation failures move `saga_state` to `MANUAL_INTERVENTION` and increment `saga_manual_intervention_total`.
3. **Coordinating `UNKNOWN` Payment With 15-Minute Inventory Expiry:** If `InventoryReservationExpired` arrives while `saga_state == WAITING_PAYMENT`, `order-service` records the expiry note and **does not** prematurely fail the order—it awaits authoritative `PaymentCaptured` (which triggers `ConfirmInventory` -> `InventoryConfirmFailed` -> `RefundPayment` -> `FAILED`) or `PaymentDeclined` (which triggers idempotent `ReleaseInventory` -> `FAILED`).

---

## 2. File List

### Database Migration & Configuration (2)
1. **Added:** `order-service/src/main/resources/db/migration/V2__init_order_saga_schema.sql` — creates `saga_state` (with partial deadline index `WHERE status NOT IN ('COMPLETED','FAILED','MANUAL_INTERVENTION')`) and `saga_inbox` (`message_id PK`).
2. **Modified:** `order-service/src/main/resources/application.yml` — adds `spring.kafka.consumer.*` (`group-id: order-saga-orchestrator`, `enable-auto-commit: false`), `flashcart.outbox.topics.*` per-command routing (`ReserveInventory`/`ConfirmInventory`/`ReleaseInventory` -> `inventory.commands.v1`; `ChargePayment`/`RefundPayment` -> `payment.commands.v1`), and `flashcart.order.saga.*` (`enabled`, `watchdog-enabled`, `poll-interval-ms`, `initial-delay-ms`, `batch-size`, `step-timeout-seconds`, `max-retries`).

### Domain, Entities, Config & Repository (6)
3. **Added:** `order-service/src/main/java/com/flashcart/order/saga/SagaStatus.java` & `SagaStep.java` — enums for `saga_state.status` and `saga_state.current_step`.
4. **Added:** `order-service/src/main/java/com/flashcart/order/domain/SagaStateEntity.java` & `SagaInboxEntity.java` — JPA schema-validation entities (`ddl-auto: validate`).
5. **Modified:** `order-service/src/main/java/com/flashcart/order/config/OrderProperties.java` — adds `Saga` nested configuration record.
6. **Added:** `order-service/src/main/java/com/flashcart/order/saga/OrderSchedulingConfig.java` — conditional `@EnableScheduling` for the watchdog.
7. **Added:** `order-service/src/main/java/com/flashcart/order/saga/OrderSagaRepository.java` — JDBC operations for `saga_state` (insert, `SELECT ... FOR UPDATE`, optimistic update, `FOR UPDATE SKIP LOCKED` deadline claims), `saga_inbox` (`ON CONFLICT DO NOTHING`), and `orders` status/history updates.

### Orchestrator, Watchdog, Kafka Consumer & Metrics (7)
8. **Added:** `order-service/src/main/java/com/flashcart/order/metrics/SagaMetrics.java` — `saga_started_total`, `saga_completed_total{outcome}`, `saga_step_retries_total{step}`, `saga_compensations_total{step, outcome}`, `saga_manual_intervention_total{step}`.
9. **Added:** `order-service/src/main/java/com/flashcart/order/saga/SagaOrchestrator.java` — initiates `saga_state` + `ReserveInventory` command atomically inside `OrderService.createOrder(...)`, handles all replies from `inventory.events.v1` and `payment.events.v1` with correlation/step/operationKey validation, reverse-order compensation, defensive late-capture refund, and `MANUAL_INTERVENTION` escalation.
10. **Added:** `order-service/src/main/java/com/flashcart/order/saga/SagaWatchdogService.java` & `SagaWatchdogScheduler.java` — bounded `FOR UPDATE SKIP LOCKED` watchdog retrying timed-out steps with exponential backoff, never treating `WAITING_PAYMENT` timeout as `DECLINED`, and escalating exhausted compensations to `MANUAL_INTERVENTION`.
11. **Added:** `order-service/src/main/java/com/flashcart/order/saga/OrderSagaKafkaConfig.java` & `OrderSagaReplyConsumer.java` — `@KafkaListener` on `inventory.events.v1` and `payment.events.v1` with `AckMode.RECORD`, 3 retries + `order.saga.replies.v1.DLT`, and `NewTopic` provisioning for all Saga topics.
12. **Modified:** `order-service/src/main/java/com/flashcart/order/service/OrderService.java` & `OrderController.java` — atomically initializes `saga_state` + `ReserveInventory` outbox command inside `createOrder(...)` and returns **`202 Accepted`** for fresh orders (`200 OK` preserved for idempotent replays).

### Tests & Documentation (4)
13. **Modified:** `OrderApiIntegrationTest.java`, `OrderOutboxIntegrationTest.java`, `OrderServiceApplicationTests.java` — update fresh `POST /orders` assertion from `201` to `202` (preserving `200` replay & `409` conflict checks), add `flashcart.order.saga.enabled=false` / `watchdog-enabled=false` on non-Saga tests, and verify atomic `saga_state` + `ReserveInventory` outbox creation & rollback.
14. **Added:** `order-service/src/test/java/com/flashcart/order/SagaOrchestratorIntegrationTest.java` — PostgreSQL + Kafka Testcontainers + WireMock (`catalog-service`) + controllable `MutableClock` verifying:
    - Happy path (`POST /orders` `202` -> `ReserveInventory` -> `InventoryReserved` -> `ChargePayment` -> `PaymentCaptured` -> `ConfirmInventory` -> `InventoryConfirmed` -> `CONFIRMED` + `OrderConfirmed`).
    - Out of stock (`InventoryReservationFailed` -> `FAILED` + `OrderFailed`).
    - Payment decline (`PaymentDeclined` -> `COMPENSATING_INVENTORY` -> `ReleaseInventory` -> `InventoryReleased` -> `FAILED`).
    - Uncertain payment + inventory expiry during payment (`InventoryReservationExpired` during `WAITING_PAYMENT` does NOT fail order -> late `PaymentCaptured` -> `ConfirmInventory` -> `InventoryConfirmFailed` -> `COMPENSATING_PAYMENT` -> `RefundPayment` -> `PaymentRefunded` -> `FAILED`).
    - Duplicate & reordered replies (same `messageId` dropped; stale reply ignored; wrong `operationKey` rejected; late `PaymentCaptured` on `FAILED` order triggers defensive `RefundPayment`).
    - Compensation failure -> watchdog retries -> exhaustion -> `MANUAL_INTERVENTION` (order NOT finalized to `FAILED` while unresolved, `saga_manual_intervention_total` incremented).
    - Watchdog timeout retry & orchestrator restart recovery from durable `saga_state` + `outbox_event`.
15. **Modified:** `docs/metrics.md` & `docs/plans/p7-saga-orchestrator.md` (`Completed`).

---

## 3. Verification Plan (Progressive Testing Policy)
1. **During implementation:** Compile `order-service` and run focused `SagaOrchestratorIntegrationTest`.
2. **At checkpoint completion:** Run affected-module verification (`./mvnw -pl order-service -am verify`), confirming all state-machine, API, outbox, and Saga orchestrator tests pass together.
