# Phase 7 — Saga Failure Matrix & Missing Recovery Tests (`p7-saga-failure-tests`)

> **Status:** Completed — all planned failure recovery tests (`SagaFailureRecoveryIntegrationTest`: 3/3), real 4-service E2E + crash/restart verification, and [docs/saga-failure-matrix.md](file:///Users/arya/Desktop/FlashKart/docs/saga-failure-matrix.md) are complete.  
> **Depends On:** [p7-saga-design.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p7-saga-design.md), [p7-saga-participants.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p7-saga-participants.md) (Completed), and [p7-saga-orchestrator.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p7-saga-orchestrator.md) (Completed).  
> **Goal:** Produce `docs/saga-failure-matrix.md` mapping every Saga step and compensation to failure behavior and concrete automated test evidence, implement **only** the missing failure/recovery tests (zero duplication of existing coverage), and execute a real-service multi-JVM end-to-end + crash/restart recovery verification.

---

## 1. Existing Passing Coverage Audit (No Duplication Planned)

| Failure Category | Already Verified By Existing Passing Tests |
| :--- | :--- |
| **Order + Saga + Outbox Atomic Rollback** | `OrderApiIntegrationTest.rollsBackAllTablesAtomicallyWhenPersistenceFailsAndExposesMetrics` (6 tables rolled back to `0` rows) |
| **Concurrent `POST /orders` Idempotency** | `OrderApiIntegrationTest.twentyConcurrentIdenticalPostsCreateExactlyOneOrder` (`1` `202` + `19` `200`, `1` `saga_state`) |
| **Outbox Broker Outage & Concurrent Claims** | `OrderOutboxIntegrationTest` (`failureLeavesEventPendingAndRecoveryPublishesSameStableEventId`, `concurrentWorkersClaimDisjointSkipLockedBatchesWithoutDuplicates`) |
| **Inventory Participant Failures, Duplicates, Expiry & DLT** | `InventorySagaParticipantIntegrationTest` (multi-SKU `OUT_OF_STOCK` `Savepoint` rollback, 10 concurrent duplicates replaying stable `reply_event_id`, late `ReleaseInventory` no-op, `InventoryReservationExpired`, DLT) |
| **Payment Participant Uncertainty, Duplicates, Restart & DLT** | `PaymentSagaParticipantIntegrationTest` & `PaymentProcessingIntegrationTest` (50 concurrent charges -> `1` financial charge, `CHARGE_BEFORE_TIMEOUT` -> `WAITING_RECONCILIATION` -> correlated `PaymentCaptured`, uncertain `RefundPayment` reconciliation, unfinished `IN_PROGRESS` resume, abandoned `INITIATED` crash recovery, DLT) |
| **Orchestrator Happy Path, Decline, Expiry-During-Payment, Late/Duplicate Replies & Non-Retryable Compensation** | `SagaOrchestratorIntegrationTest` (4/4: happy path, `OUT_OF_STOCK`, `PaymentDeclined` -> `ReleaseInventory` -> `FAILED`, `InventoryReservationExpired` during `WAITING_PAYMENT` + late capture -> `RefundPayment` -> `FAILED`, duplicate/reordered replies, non-retryable `PaymentRefundFailed` -> `MANUAL_INTERVENTION`, defensive late `PaymentCaptured` refund) |

---

## 2. Uncovered Gaps Identified & Targeted Plan

| Gap # | Uncovered Failure Scenario | Planned Automated / Live Verification |
| :--- | :--- | :--- |
| **Gap 1** | **Concurrent Watchdog + Reply Processing Race** (`SagaWatchdogService` and `SagaOrchestrator.handleRawReply` hitting the same `orderId` simultaneously at `step_deadline_at`) | New test in `SagaFailureRecoveryIntegrationTest`: 2 virtual threads behind a `CountDownLatch` start gate simultaneously invoke `watchdogService.processTimedOutBatch()` and `orchestrator.handleRawReply(InventoryReserved)` -> assert zero exceptions, zero lost transitions, exact `WAITING_PAYMENT` state and `orders.status == PAYMENT_PENDING`. |
| **Gap 2** | **Retryable Compensation Interruption, Watchdog Exhaustion & `ConfirmInventory` Timeout -> Refund** | New test in `SagaFailureRecoveryIntegrationTest`: (a) `InventoryReleaseFailed(retryable=true)` retries up to `maxRetries` via orchestrator/watchdog and escalates to `MANUAL_INTERVENTION` while keeping `orders.status == PAYMENT_PENDING` (non-finalized); (b) `WAITING_INVENTORY_CONFIRM` exhausting watchdog retries automatically transitions to `COMPENSATING_PAYMENT` and emits `RefundPayment`. |
| **Gap 3** | **Delayed / Unpublished Outbox + Orchestrator Crash & Restart Recovery (Kafka Outage)** | New test in `SagaFailureRecoveryIntegrationTest`: create order (`ReserveInventory` pending in `outbox_event`), simulate Kafka outage/delay while `order-service` has unpublished commands, then recover relay & consume replies -> proves durable `saga_state` + `outbox_event` complete the order to `CONFIRMED` with zero duplicates. |
| **Gap 4** | **Real Multi-Service End-to-End + Real Process Crash/Restart Recovery** | Live local verification against Docker Compose PostgreSQL + Kafka running real `catalog-service` (`8081`), `inventory-service` (`8084`), `payment-service` (`8086`, `--spring.profiles.active=sim-gateway`), and `order-service` (`8085`):<br>1. **Real E2E Happy Path:** `POST /orders` (`202`) -> automatic Kafka orchestration across all 3 real services -> `GET /orders/{id}` reaches `CONFIRMED`, `inventory` `on_hand` deducted & `reserved == 0`, `payment` `CAPTURED`.<br>2. **Real Service Crash & Restart:** Stop `payment-service` while `order-service` creates a new order (`WAITING_PAYMENT`, `ChargePayment` queued in `payment.commands.v1`), restart `payment-service` -> verifies automatic catch-up, `CONFIRMED` order, and **exact `1` financial charge** in `payment_db`. |

---

## 3. File List

### New Test File (1)
1. `order-service/src/test/java/com/flashcart/order/SagaFailureRecoveryIntegrationTest.java` — PostgreSQL + Kafka Testcontainers + WireMock closing Gaps 1, 2, and 3 without duplicating `SagaOrchestratorIntegrationTest`.

### New & Updated Documentation (2)
2. `docs/saga-failure-matrix.md` — comprehensive matrix mapping every Saga step and compensation to failure behavior, invariants preserved, and exact automated/live test evidence.
3. `docs/plans/p7-saga-failure-tests.md` — updated to `Completed` with actual test and real-service restart results.

---

## 4. Verification Plan (Progressive Testing Policy)
1. **Focused test run:** `./mvnw -pl order-service -am test -Dtest=SagaFailureRecoveryIntegrationTest -Dsurefire.failIfNoSpecifiedTests=false`
2. **Real-service E2E + restart recovery:** Start `catalog-service`, `inventory-service`, `payment-service` (`sim-gateway`), and `order-service` locally against Docker Compose PostgreSQL + Kafka, verify happy path and real `payment-service` crash/restart recovery, then cleanly stop the temporary local processes.
3. **Checkpoint verification:** `./mvnw -pl order-service -am verify` (full-reactor verify reserved for Phase 7 closure if needed).
