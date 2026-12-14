# Phase 6 — Payment Processing, Refunds & Reconciliation (`p6-payment-processing`)

> **Status:** Completed — split-transaction charge/refund, 2s gateway timeout, leased `FOR UPDATE SKIP LOCKED` reconciliation, `outbox-starter` (`payment.events.v1`), and required Prometheus metrics verified (`./mvnw -pl payment-service -am verify`: 46/46 tests passed in 44.3s).  
> **Depends On:** [p6-payment-design.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p6-payment-design.md) (Approved), [p6-fake-gateway.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p6-fake-gateway.md) (Completed), and `outbox-starter` ([p5-outbox-starter.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p5-outbox-starter.md), Completed).  
> **Scope:** Flyway `V2` payment ledger & outbox schema, domain-owned `PaymentStatus` state machine, split-transaction `charge(orderId, amountCents, currency)` and `refund(orderId)` against the simulated HTTP gateway (2s timeout, outside DB transactions), multi-instance-safe scheduled reconciliation of `UNKNOWN` and abandoned `INITIATED` payments/refunds, `outbox-starter` Kafka publishing (`payment.events.v1`), and required Prometheus metrics.

---

## 1. Why Split Transactions, Optimistic Locks & Leased Reconciliation Are Essential

1. **Zero Database Locks Over Network I/O:** Calling `/sim-gateway/**` inside a PostgreSQL transaction would pin HikariCP connections for up to 2 seconds per request. Every charge, refund, and reconciliation therefore executes:
   - **Tx1 (Claim/Lease):** Short ACID transaction persists `INITIATED` (or claims a reconciliation lease via `FOR UPDATE SKIP LOCKED` + `last_attempt_at` bump) and commits immediately.
   - **Gateway HTTP Call:** Runs outside any DB transaction with a configurable `2000 ms` read timeout and stable deterministic `gateway_idempotency_key` (`charge:<orderId>`, `refund:<paymentId>`).
   - **Tx2 (Outcome + Outbox):** Short ACID transaction verifies `WHERE id = ? AND version = ?`, transitions state via `PaymentStatus.assertCanTransitionTo(...)`, and inserts the `EventEnvelope` into `outbox_event` atomically.
2. **Preventing Double-Charging Under 50 Concurrent Requests:** PostgreSQL's `UNIQUE (order_id)` and `UNIQUE (idempotency_key)` allow **at most one** thread to win Tx1 (`INSERT ... ON CONFLICT DO NOTHING`); the remaining 49 callers never call the gateway, increment `payment_duplicate_prevented_total`, and receive `200 OK` (if resolved) or `202 Accepted` (if still `INITIATED`/`UNKNOWN`), or `409 Conflict` on amount/currency/key mismatch.
3. **Never Blindly Retrying Definitive Declines:** A `DECLINED` response from the gateway is recorded durably as terminal `DECLINED` + `PaymentDeclined` outbox event; replays return the stored `DECLINED` result without calling the gateway again. Only ambiguous transport/`5xx`/timeout outcomes become recoverable `UNKNOWN`.

---

## 2. REST API & Metrics Contract

| Endpoint | Required Headers | Behavior |
| :--- | :--- | :--- |
| `POST /payments` | `Idempotency-Key` | Charges `orderId` for `amountCents` + `currency` (`201 Created` fresh resolved, `200 OK` replay resolved, `202 Accepted` `INITIATED`/`UNKNOWN`, `409` `IDEMPOTENCY_CONFLICT` / `ORDER_PAYMENT_ALREADY_EXISTS`, `400` validation). |
| `POST /payments/orders/{orderId}/refund` | `Idempotency-Key` | Refunds a `CAPTURED` payment (`200 OK` completed/replayed, `202 Accepted` `INITIATED`/`UNKNOWN`, `409` `INVALID_PAYMENT_STATE` / `IDEMPOTENCY_CONFLICT`, `404` `PAYMENT_NOT_FOUND`). |
| `GET /payments/orders/{orderId}` | *(none)* | Returns current payment state, `gatewayRef`, `attempts`, and refund status (`200 OK` or `404 PAYMENT_NOT_FOUND`). |

### Required Prometheus Metrics (`/actuator/prometheus`)
- `payment_charges_total{result}` (`captured`, `declined`, `unknown`, `replayed`, `conflict`, `error`)
- `payment_duplicate_prevented_total` (incremented whenever duplicate charge/refund is intercepted before calling the gateway)
- `payment_reconciliation_outcomes_total{type="charge|refund", outcome="captured|declined|refunded|not_found_declined|failed_retry"}`
- `payment_unknown_pending` (Gauge: `COUNT(*) FROM payment WHERE status = 'UNKNOWN'`)
- `outbox_pending_events` & `payment_outbox_published_total` (auto-configured via `com.flashcart:outbox-starter`)

---

## 3. File List

### Build, Config & Database Migration (3)
1. **Modified:** `payment-service/pom.xml` — add `com.flashcart:outbox-starter`, `org.springframework.kafka:spring-kafka`, and test dependency `org.testcontainers:kafka`.
2. **Modified:** `payment-service/src/main/resources/application.yml` — add `spring.kafka.*` (`acks: all`, `enable.idempotence: true`), `flashcart.outbox.*` (`topic.name: payment.events.v1`, `source: payment-service`, `metrics.prefix: payment.outbox`), `flashcart.payment.gateway.*` (`base-url`, `connect-timeout-ms: 1000`, `read-timeout-ms: 2000`), and `flashcart.payment.reconciliation.*` (`enabled`, `poll-interval-ms`, `initial-delay-ms`, `batch-size`, `stale-initiated-seconds`, `lease-seconds`, `max-batches-per-run`).
3. **Added:** `payment-service/src/main/resources/db/migration/V2__init_payment_ledger_schema.sql` — creates `payment`, `payment_refund`, and `outbox_event` with all `UNIQUE`, `CHECK`, and partial reconciliation/outbox indexes from [p6-payment-design.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p6-payment-design.md).

### Domain, Entities, Config & Repository (9 Added)
4. `payment-service/src/main/java/com/flashcart/payment/domain/PaymentStatus.java` — 6-state domain enum (`INITIATED`, `AUTHORIZED`, `CAPTURED`, `DECLINED`, `REFUNDED`, `UNKNOWN`) owning `canTransitionTo`, `assertCanTransitionTo`, and `isTerminal`.
5. `payment-service/src/main/java/com/flashcart/payment/domain/RefundStatus.java` — 4-state refund enum (`INITIATED`, `COMPLETED`, `FAILED`, `UNKNOWN`).
6. `payment-service/src/main/java/com/flashcart/payment/domain/PaymentEntity.java`, `PaymentRefundEntity.java`, `OutboxEventEntity.java` — JPA schema-validation entities (`ddl-auto: validate`).
7. `payment-service/src/main/java/com/flashcart/payment/config/PaymentProperties.java` — `@ConfigurationProperties(prefix = "flashcart.payment")` (gateway URL/timeouts, reconciliation settings).
8. `payment-service/src/main/java/com/flashcart/payment/config/PaymentClockConfig.java` & `PaymentSchedulingConfig.java` — controllable `Clock` bean and conditional `@EnableScheduling`.
9. `payment-service/src/main/java/com/flashcart/payment/repository/PaymentJdbcRepository.java` — atomic `INSERT ... ON CONFLICT DO NOTHING` claims, optimistic `WHERE id = ? AND version = ?` updates, `FOR UPDATE SKIP LOCKED` reconciliation lease claims (for both `payment` and `payment_refund`), and `outbox_event` inserts.

### Gateway Client, Events, Metrics, Services & API (10 Added)
10. `payment-service/src/main/java/com/flashcart/payment/client/PaymentGatewayClient.java` — `RestClient` HTTP client with 2s read timeout calling `/charges`, `/charges/by-key/{key}`, `/refunds`, `/refunds/by-key/{key}` and classifying outcomes cleanly (`CAPTURED`, `DECLINED`, `UNKNOWN`, `NOT_FOUND`).
11. `payment-service/src/main/java/com/flashcart/payment/event/PaymentEventPayload.java` — Java `record` for `PaymentCaptured`, `PaymentDeclined`, `PaymentRefunded` inside `EventEnvelope`.
12. `payment-service/src/main/java/com/flashcart/payment/metrics/PaymentMetrics.java` — registers `payment_charges_total`, `payment_duplicate_prevented_total`, `payment_reconciliation_outcomes_total`, and `payment_unknown_pending` gauge.
13. `payment-service/src/main/java/com/flashcart/payment/api/error/PaymentException.java` & `PaymentExceptionHandler.java` — RFC 7807 `ProblemDetail` responses.
14. `payment-service/src/main/java/com/flashcart/payment/api/dto/PaymentDtos.java` — Java `record`s (`ChargePaymentRequest`, `RefundPaymentRequest`, `PaymentResponse`, `RefundResponse`).
15. `payment-service/src/main/java/com/flashcart/payment/service/PaymentService.java` — split-transaction `charge(...)`, `refund(...)`, and `getByOrderId(...)` with SHA-256 request fingerprinting, concurrent duplicate protection, and atomic outbox recording.
16. `payment-service/src/main/java/com/flashcart/payment/service/PaymentReconciliationService.java` & `PaymentReconciliationScheduler.java` — bounded, multi-instance-safe `FOR UPDATE SKIP LOCKED` lease-claim (TxA) -> external gateway lookup -> optimistic outcome + outbox commit (TxB) for both payments (`UNKNOWN` and stale `INITIATED`) and refunds (`UNKNOWN` and stale `INITIATED`).
17. `payment-service/src/main/java/com/flashcart/payment/api/controller/PaymentController.java` — exposes `POST /payments`, `POST /payments/orders/{orderId}/refund`, and `GET /payments/orders/{orderId}`.

### Tests & Documentation (4)
18. **Modified:** `PaymentServiceApplicationTests.java` & `SimGatewayIntegrationTest.java` — set `flashcart.outbox.relay.enabled=false`, `flashcart.outbox.topic.auto-create=false`, `flashcart.payment.reconciliation.enabled=false` on non-Kafka/non-reconciler tests so they stay fast and isolated.
19. **Added:** `payment-service/src/test/java/com/flashcart/payment/domain/PaymentStateMachineTest.java` — exhaustive `@ParameterizedTest` covering every legal and illegal `PaymentStatus` transition.
20. **Added:** `payment-service/src/test/java/com/flashcart/payment/PaymentProcessingIntegrationTest.java` — PostgreSQL + Kafka Testcontainers (`@ActiveProfiles("sim-gateway")`, real HTTP calls to `/sim-gateway/**`, controllable `MutableClock`, 2s timeout) covering:
    - **50 concurrent charges for one order** (Java 21 virtual threads + start gate) -> **exact `1` financial charge** in `sim_gateway_charge`, `payment_duplicate_prevented_total >= 49`, `1` `PaymentCaptured` event on `payment.events.v1`.
    - **Timeout recovery (`CHARGE_BEFORE_TIMEOUT`):** `UNKNOWN` (`202`), `payment_unknown_pending == 1`, zero premature decline -> reconciliation transitions `UNKNOWN -> CAPTURED` + `PaymentCaptured` outbox event.
    - **Crash recovery (abandoned `INITIATED`):** `INITIATED` row aged past `staleInitiatedSeconds` with already-committed gateway charge -> reconciliation recovers `INITIATED -> CAPTURED` without double-charging.
    - **Final decline (`DECLINE`):** `DECLINED` + `PaymentDeclined` outbox event; replay returns `DECLINED` with zero additional gateway calls.
    - **Payload conflict (`409`):** mismatched amount/currency or different key for same order -> `409 Conflict` with zero gateway calls.
    - **Concurrent reconciliation:** `8` `UNKNOWN` payments swept by `4` concurrent virtual-thread workers (`batchSize = 2`) -> all `8` resolved once, zero duplicate outbox events.
    - **Repeated refunds & uncertain-refund recovery:** `CHARGE_BEFORE_TIMEOUT` refund -> `UNKNOWN` (`202`) -> refund reconciliation -> `CAPTURED -> REFUNDED` + `PaymentRefunded` -> repeated refund replays `200 OK` with **exact `1`** financial refund in `sim_gateway_refund`.
    - **Prometheus metrics check:** verifies `payment_charges_total`, `payment_duplicate_prevented_total`, `payment_reconciliation_outcomes_total`, `payment_unknown_pending`, and `outbox_pending_events`.
21. **Modified:** `docs/metrics.md` & `docs/plans/p6-payment-processing.md` (`Completed`).

---

## 4. Verification Plan (Progressive Testing Policy)
1. **During implementation:** Compile `payment-service` and run focused `PaymentStateMachineTest` and `PaymentProcessingIntegrationTest`.
2. **At checkpoint completion:** Run affected-module verification (`./mvnw -pl payment-service -am verify`).
3. **Unrelated modules** will not be rerun (`pom.xml`, `common`, and `outbox-starter` remain unchanged).
