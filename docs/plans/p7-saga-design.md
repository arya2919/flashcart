# Phase 7 — Checkout Saga Orchestration Design (`p7-saga-design`)

> **Status:** Completed — Phase 7 closed (`309/309` full-reactor tests green; failure matrix & live 4-service E2E + crash/restart evidence recorded in [docs/saga-failure-matrix.md](file:///Users/arya/Desktop/FlashKart/docs/saga-failure-matrix.md)).  
> **Depends On:** Completed Phases 0–6 (`order-service`, `inventory-service`, `payment-service`, `outbox-starter`, `common`).  
> **Goal:** Design an orchestrated, durable, crash-recoverable Checkout Saga coordinating `order-service`, `inventory-service`, and `payment-service` over Kafka using versioned command/reply contracts, atomic inbox/state/outbox persistence, explicit compensation states, and safe coordination between 15-minute inventory reservation expiry and `payment-service` `UNKNOWN` reconciliation.

---

## 1. Why Orchestration Over Choreography & Saga Isolation Limitations

### 1.1 Orchestration vs. Choreography
| Dimension | Choreography (Event-Driven Mesh) | Orchestration (**Selected: `order-service` Orchestrator**) |
| :--- | :--- | :--- |
| **Workflow Visibility** | Implicit — scattered across every service's Kafka consumers. | Explicit — single durable `saga_state` + `order_status_history` in `order_db`. |
| **Multi-Step Compensation** | Fragile — e.g., `ConfirmInventory` failing after `PaymentCaptured` requires `inventory-service` to know about `payment-service` refunds (cyclic coupling). | Clean — `order-service` drives `RefundPayment` -> `ReleaseInventory` explicitly while `inventory-service` and `payment-service` remain decoupled domain services. |
| **Deadline & Crash Recovery** | Hard to detect stalled workflows globally. | Built-in via `saga_state.step_deadline_at` sweeper (`FOR UPDATE SKIP LOCKED`). |
| **Trade-Off** | Lower central coupling for simple 2-step flows. | Orchestrator must remain thin (workflow state machine only—never duplicate inventory or payment business logic). |

### 1.2 Saga Isolation Limitations (ACD Without Global `I`)
Distributed Sagas provide **A**tomicity (via semantic compensations), eventual **C**onsistency, and **D**urability—but **no global Isolation (`I`)** across databases. FlashCart explicitly mitigates the three resulting anomalies:

1. **Dirty Reads (Uncommitted Intermediate States):** External readers can observe an order in `PENDING`, `INVENTORY_RESERVED`, `PAYMENT_PENDING`, or `PAID` before it completes or compensates. **Mitigation:** Explicit intermediate `OrderStatus` values and semantic locks (`HELD` inventory reservations) communicate in-flight state clearly rather than exposing partial side effects as final.
2. **Lost Updates (Concurrent User Cancel vs. Async Reply):** A user cancellation can race with an in-flight `PaymentCaptured` event. **Mitigation:** Optimistic `version` checks (`WHERE id = ? AND version = ?`) on `orders` and `saga_state`, plus automatic defensive refund (`RefundPayment`) if a late `PaymentCaptured` arrives after `CANCELLED`/`FAILED`.
3. **Expiry-vs-Payment Race:** A slow gateway capture (or `UNKNOWN` reconciliation) can finish after the 15-minute inventory hold expired. **Mitigation:** `inventory-service` rejects `ConfirmInventory` with `InventoryConfirmFailed(RESERVATION_EXPIRED)`, and the orchestrator compensates by issuing `RefundPayment` (`refund:<orderId>`) and transitioning `PAID -> FAILED`.

---

## 2. Versioned Command/Event Contracts (`common`) & Four Saga Topics

### 2.1 Four Saga Topics (All Partitioned by `orderId`)
| Kafka Topic | Direction | Partition Key | Messages |
| :--- | :--- | :--- | :--- |
| `inventory.commands.v1` | `order-service` -> `inventory-service` | `orderId` | `ReserveInventory`, `ConfirmInventory`, `ReleaseInventory` |
| `inventory.events.v1` | `inventory-service` -> `order-service` | `orderId` | `InventoryReserved`, `InventoryReservationFailed`, `InventoryConfirmed`, `InventoryConfirmFailed`, `InventoryReleased`, `InventoryReleaseFailed` |
| `payment.commands.v1` | `order-service` -> `payment-service` | `orderId` | `ChargePayment`, `RefundPayment` |
| `payment.events.v1` | `payment-service` -> `order-service` | `orderId` | `PaymentCaptured`, `PaymentDeclined`, `PaymentRefunded`, `PaymentRefundFailed` |

*(Public domain lifecycle notifications continue to publish on `order.events.v1`: `OrderCreated`, `OrderConfirmed`, `OrderCancelled`, `OrderFailed`.)*

### 2.2 Versioned Envelope (`com.flashcart.common.event.saga.SagaMessage<T>`)
Every command and reply carries a uniform, immutable Java `record` contract in `common` (versioned `schemaVersion = 1`):
- `UUID messageId` — unique per message (also Kafka `eventId` header; primary key for consumer `saga_inbox` deduplication).
- `UUID orderId` — Saga instance ID & Kafka partition key.
- `UUID correlationId` — root checkout correlation ID (propagated end-to-end across all commands/replies/logs).
- `UUID causationId` — `messageId` of the command or event that directly triggered this message.
- `String operationKey` — deterministic idempotency key for the target service (`reserve:<orderId>`, `confirm:<orderId>`, `release:<orderId>`, `charge:<orderId>`, `refund:<orderId>`).
- `String messageType` — exact command/reply discriminator.
- `int schemaVersion` — `1`.
- `String source` — producing service (`order-service`, `inventory-service`, `payment-service`).
- `Instant occurredAt` — UTC timestamp.
- `T payload` — typed Java `record` payload.

### 2.3 Command & Reply Payloads (Including Compensation Replies)
| Message Type | Topic | Key Payload Fields |
| :--- | :--- | :--- |
| `ReserveInventory` | `inventory.commands.v1` | `orderId`, `items: [{ sku, quantity }]` (`operationKey = reserve:<orderId>`) |
| `InventoryReserved` | `inventory.events.v1` | `orderId`, `expiresAt` (15-min hold deadline) |
| `InventoryReservationFailed` | `inventory.events.v1` | `orderId`, `errorCode` (`OUT_OF_STOCK`, `SKU_NOT_FOUND`), `failingSku`, `reason` |
| `ChargePayment` | `payment.commands.v1` | `orderId`, `amountCents`, `currency` (`operationKey = charge:<orderId>`) |
| `PaymentCaptured` | `payment.events.v1` | `paymentId`, `orderId`, `amountCents`, `currency`, `gatewayRef` |
| `PaymentDeclined` | `payment.events.v1` | `paymentId`, `orderId`, `reason` |
| `ConfirmInventory` | `inventory.commands.v1` | `orderId` (`operationKey = confirm:<orderId>`) |
| `InventoryConfirmed` | `inventory.events.v1` | `orderId` |
| `InventoryConfirmFailed` | `inventory.events.v1` | `orderId`, `errorCode` (`RESERVATION_EXPIRED`, `RESERVATION_ALREADY_RELEASED`), `reason` |
| `ReleaseInventory` *(Compensation)* | `inventory.commands.v1` | `orderId`, `reason` (`operationKey = release:<orderId>`) |
| `InventoryReleased` *(Comp. Success)* | `inventory.events.v1` | `orderId` |
| `InventoryReleaseFailed` *(Comp. Failure)* | `inventory.events.v1` | `orderId`, `errorCode`, `reason`, `retryable` |
| `RefundPayment` *(Compensation)* | `payment.commands.v1` | `orderId`, `reason` (`operationKey = refund:<orderId>`) |
| `PaymentRefunded` *(Comp. Success)* | `payment.events.v1` | `paymentId`, `orderId`, `gatewayRefundRef` |
| `PaymentRefundFailed` *(Comp. Failure)* | `payment.events.v1` | `paymentId`, `orderId`, `reason`, `retryable` |

---

## 3. Durable `saga_state`, `saga_inbox` & Atomic Persistence

### 3.1 `saga_state` (Owned by `order_db` via Flyway)
| Column | Type | Constraints | Purpose |
| :--- | :--- | :--- | :--- |
| `order_id` | `UUID` | `PRIMARY KEY REFERENCES orders(id)` | 1:1 Saga instance per order |
| `current_step` | `VARCHAR(48)` | `NOT NULL` | `RESERVE_INVENTORY`, `CHARGE_PAYMENT`, `CONFIRM_INVENTORY`, `RELEASE_INVENTORY`, `REFUND_PAYMENT`, `COMPLETED`, `COMPENSATED`, `MANUAL_INTERVENTION` |
| `status` | `VARCHAR(32)` | `NOT NULL`, `CHECK (...)` | `STARTED`, `WAITING_INVENTORY_RESERVE`, `WAITING_PAYMENT`, `WAITING_INVENTORY_CONFIRM`, `COMPENSATING_INVENTORY`, `COMPENSATING_PAYMENT`, `COMPLETED`, `FAILED`, `MANUAL_INTERVENTION` |
| `expected_reply` | `VARCHAR(64)` | `NULL` | Expected reply type for current step (guards against reordered/stale replies) |
| `correlation_id` | `UUID` | `NOT NULL` | End-to-end trace correlation ID |
| `last_command_id` | `UUID` | `NULL` | `messageId` of most recent emitted command |
| `retry_count` | `INTEGER` | `NOT NULL DEFAULT 0`, `CHECK (retry_count >= 0)` | Retries attempted for `current_step` |
| `max_retries` | `INTEGER` | `NOT NULL DEFAULT 3`, `CHECK (max_retries >= 0)` | Max retries before failure/escalation |
| `step_deadline_at` | `TIMESTAMPTZ` | `NULL` | Next timeout/retry deadline for active step |
| `reservation_expires_at` | `TIMESTAMPTZ` | `NULL` | Stored from `InventoryReserved.expiresAt` to coordinate expiry with payment reconciliation |
| `failure_reason` | `VARCHAR(255)` | `NULL` | Diagnostic reason for failure/compensation |
| `version` | `BIGINT` | `NOT NULL DEFAULT 0` | Optimistic concurrency guard |
| `created_at` / `updated_at` | `TIMESTAMPTZ` | `NOT NULL` | Audit timestamps |

**Partial Index:** `idx_saga_state_deadline ON saga_state (step_deadline_at ASC, order_id ASC) WHERE status NOT IN ('COMPLETED', 'FAILED', 'MANUAL_INTERVENTION')`.

### 3.2 `saga_inbox` (Idempotent Consumer Deduplication)
Every Saga participant (`order_db`, `inventory_db`, `payment_db`) owns its own `saga_inbox` table (`message_id UUID PRIMARY KEY`, `order_id UUID NOT NULL`, `message_type VARCHAR(64) NOT NULL`, `processed_at TIMESTAMPTZ NOT NULL`).

### 3.3 Atomic 4-Table Persistence Rule
Every Saga reaction in `order-service` (and every command execution in `inventory-service` / `payment-service`) executes inside **one local PostgreSQL ACID transaction**:
1. `INSERT INTO saga_inbox (message_id, ...) ON CONFLICT (message_id) DO NOTHING` — if `0` rows inserted, the message is a duplicate; commit Kafka offset and return immediately.
2. Mutate domain state (`orders` + `order_status_history` in `order-service`, or `stock_item`/`reservation` in `inventory-service`, or `payment` Tx1/Tx2 in `payment-service`).
3. Update `saga_state` (`current_step`, `status`, `expected_reply`, `step_deadline_at`, `version = version + 1`).
4. `INSERT INTO outbox_event` (next command or reply, routed to the appropriate topic via `outbox-starter`'s `flashcart.outbox.topics.<eventType>` map!).

---

## 4. Compensation, Retries, Expiry Coordination & Manual Recovery

### 4.1 Explicit Compensation & Retry Matrix
| Step / Failure | Saga Transition | Compensation Action | Retry & Escalation |
| :--- | :--- | :--- | :--- |
| `InventoryReservationFailed` | `WAITING_INVENTORY_RESERVE -> FAILED` | None (no stock held, no charge made) | Terminal immediately (`orders.status = FAILED`) |
| `PaymentDeclined` | `WAITING_PAYMENT -> COMPENSATING_INVENTORY` | Emit `ReleaseInventory` (`release:<orderId>`) | Retry `ReleaseInventory` up to `max_retries`; on `InventoryReleased` -> `FAILED`; on exhausted retries or non-retryable `InventoryReleaseFailed` -> `MANUAL_INTERVENTION` |
| `InventoryConfirmFailed` (e.g., `RESERVATION_EXPIRED` after late capture) | `WAITING_INVENTORY_CONFIRM -> COMPENSATING_PAYMENT` | Emit `RefundPayment` (`refund:<orderId>`) -> then idempotent `ReleaseInventory` if needed | Retry `RefundPayment` up to `max_retries`; on `PaymentRefunded` -> `FAILED`; on exhausted retries or non-retryable `PaymentRefundFailed` -> `MANUAL_INTERVENTION` |
| Forward step timeout (`WAITING_INVENTORY_RESERVE` / `WAITING_INVENTORY_CONFIRM`) | Stay in step, `retry_count++`, exponential backoff (`5s, 15s, 45s`) | Re-emit idempotent command (`reserve:<orderId>` / `confirm:<orderId>`) | If `retry_count > max_retries`: from `RESERVE` -> `COMPENSATING_INVENTORY` (defensive release); from `CONFIRM` -> `COMPENSATING_PAYMENT` (`RefundPayment`) |

### 4.2 Coordinating Reservation Expiry With Payment Reconciliation (`UNKNOWN` Safety)
- **Rule 1 — Never Treat `UNKNOWN` as `DECLINED`:** When `payment-service` hits a gateway timeout, it stores `payment.status = UNKNOWN` and emits **no** Kafka reply until its reconciler confirms `PaymentCaptured` or `PaymentDeclined`.
- **Rule 2 — Safe `WAITING_PAYMENT` Deadline Handling:** While `saga_state.status == WAITING_PAYMENT`, `step_deadline_at` triggers at most an idempotent `ChargePayment` re-emit (which `payment-service` intercepts as `202 Accepted` without double-charging) and **never** prematurely transitions the order to `FAILED` or releases inventory before `payment-service` resolves `UNKNOWN`!
- **Rule 3 — Late Capture After 15-Minute Expiry:** If `payment-service` reconciles `UNKNOWN -> CAPTURED` *after* `reservation_expires_at` has elapsed, `order-service` receives `PaymentCaptured`, transitions `PAYMENT_PENDING -> PAID`, and sends `ConfirmInventory`. `inventory-service`'s strict expiry guard replies `InventoryConfirmFailed(RESERVATION_EXPIRED)`, which cleanly triggers `COMPENSATING_PAYMENT` (`RefundPayment`) -> `PaymentRefunded` -> `FAILED`.

### 4.3 Late, Duplicate, Reordered Replies & Manual Recovery
- **Duplicate Reply (same `messageId`):** Dropped by `saga_inbox` (`ON CONFLICT DO NOTHING`).
- **Stale/Reordered Reply (different `messageId` not matching `expected_reply`):** Ignored safely and logged **except** for **late `PaymentCaptured`** arriving on an already-`FAILED`/`CANCELLED` order—which triggers automatic defensive `RefundPayment` (`refund:<orderId>`) so customer funds are never stranded.
- **Manual Recovery (`MANUAL_INTERVENTION`):** When compensation exhausts `max_retries` or receives a non-retryable failure (`InventoryReleaseFailed` / `PaymentRefundFailed`), `saga_state` transitions to `MANUAL_INTERVENTION`, increments `saga_manual_intervention_total{step}`, preserves full `order_status_history` + `failure_reason`, and **does not finalize `orders.status` to `FAILED` while compensation remains unresolved**—ensuring customer-facing order status never claims a clean failure before inventory release or payment refund is confirmed.

---

## 5. Mermaid Sequence Diagrams

### 5.1 Happy Path
```mermaid
sequenceDiagram
    participant U as User
    participant O as order-service (Orchestrator)
    participant I as inventory-service
    participant P as payment-service

    U->>O: POST /orders (X-User-Id, Idempotency-Key)
    Note over O: Atomic Tx: orders(PENDING) + saga_state(WAITING_INVENTORY_RESERVE) + outbox(ReserveInventory)
    O-->>U: 201 Created (status=PENDING)

    O->>I: [inventory.commands.v1] ReserveInventory (key=orderId, op=reserve:orderId)
    Note over I: Atomic Tx: inbox + conditional UPDATE + outbox(InventoryReserved)
    I->>O: [inventory.events.v1] InventoryReserved (expiresAt=+15m)

    Note over O: Atomic Tx: inbox + orders(INVENTORY_RESERVED->PAYMENT_PENDING) + saga_state(WAITING_PAYMENT) + outbox(ChargePayment)
    O->>P: [payment.commands.v1] ChargePayment (key=orderId, op=charge:orderId)
    Note over P: Split Tx1 -> Gateway -> Tx2 + outbox(PaymentCaptured)
    P->>O: [payment.events.v1] PaymentCaptured (gatewayRef)

    Note over O: Atomic Tx: inbox + orders(PAID) + saga_state(WAITING_INVENTORY_CONFIRM) + outbox(ConfirmInventory)
    O->>I: [inventory.commands.v1] ConfirmInventory (key=orderId, op=confirm:orderId)
    Note over I: Atomic Tx: inbox + HELD->CONFIRMED + deduct on_hand & reserved + outbox(InventoryConfirmed)
    I->>O: [inventory.events.v1] InventoryConfirmed

    Note over O: Atomic Tx: inbox + orders(CONFIRMED) + saga_state(COMPLETED) + outbox(OrderConfirmed)
```

### 5.2 Payment Decline + Inventory Compensation
```mermaid
sequenceDiagram
    participant O as order-service (Orchestrator)
    participant I as inventory-service
    participant P as payment-service

    O->>I: [inventory.commands.v1] ReserveInventory (op=reserve:orderId)
    I->>O: [inventory.events.v1] InventoryReserved
    O->>P: [payment.commands.v1] ChargePayment (op=charge:orderId)
    P->>O: [payment.events.v1] PaymentDeclined (INSUFFICIENT_FUNDS)

    Note over O: Atomic Tx: inbox + saga_state(COMPENSATING_INVENTORY) + outbox(ReleaseInventory)
    O->>I: [inventory.commands.v1] ReleaseInventory (op=release:orderId)
    Note over I: Atomic Tx: inbox + HELD->RELEASED + restore reserved + outbox(InventoryReleased)
    I->>O: [inventory.events.v1] InventoryReleased

    Note over O: Atomic Tx: inbox + orders(FAILED) + saga_state(FAILED) + outbox(OrderFailed)
```

### 5.3 Payment Timeout (`UNKNOWN`) + Reconciliation + Late-Capture Refund Compensation
```mermaid
sequenceDiagram
    participant O as order-service (Orchestrator)
    participant I as inventory-service
    participant P as payment-service
    participant GW as SimulatedGateway

    O->>I: ReserveInventory
    I->>O: InventoryReserved (expiresAt=T+15m)
    O->>P: ChargePayment (op=charge:orderId)
    P->>GW: charge(charge:orderId)
    Note over GW: Captures funds, but response times out!
    GW--xP: 504 / Timeout
    Note over P: Stores UNKNOWN (emits NO decline event!)
    Note over O: WAITING_PAYMENT never treats UNKNOWN as DECLINED

    Note over I: T+15m passes: inventory expiry sweeper expires HELD -> EXPIRED
    Note over P,GW: T+16m: payment reconciler calls lookupCharge -> CAPTURED!
    P->>O: [payment.events.v1] PaymentCaptured

    Note over O: Atomic Tx: orders(PAID) + saga_state(WAITING_INVENTORY_CONFIRM) + outbox(ConfirmInventory)
    O->>I: [inventory.commands.v1] ConfirmInventory
    I->>O: [inventory.events.v1] InventoryConfirmFailed (RESERVATION_EXPIRED)

    Note over O: Atomic Tx: saga_state(COMPENSATING_PAYMENT) + outbox(RefundPayment)
    O->>P: [payment.commands.v1] RefundPayment (op=refund:orderId)
    P->>GW: refund(refund:paymentId)
    GW-->>P: COMPLETED
    P->>O: [payment.events.v1] PaymentRefunded

    Note over O: Atomic Tx: orders(PAID->FAILED) + saga_state(FAILED) + outbox(OrderFailed)
```

### 5.4 Orchestrator Crash Recovery
```mermaid
sequenceDiagram
    participant O as order-service (Orchestrator)
    participant DB as order_db
    participant OB as outbox-starter Relay
    participant I as inventory-service

    Note over O,DB: Atomic Tx commits: orders(PENDING) + saga_state(WAITING_INVENTORY_RESERVE) + outbox_event(ReserveInventory)
    O-xO: JVM crashes before outbox relay publishes to Kafka!

    Note over O: order-service restarts
    OB->>DB: FOR UPDATE SKIP LOCKED claims unpublished ReserveInventory
    OB->>I: [inventory.commands.v1] ReserveInventory (stable eventId)
    I->>O: [inventory.events.v1] InventoryReserved
    Note over O,DB: Loads durable saga_state from order_db and resumes seamlessly -> ChargePayment!
```

---

## 6. Observability & Proposed Verification Strategy (Prompt 7.2+)
- **Metrics (`/actuator/prometheus`):**
  - `saga_started_total`, `saga_completed_total{outcome="confirmed|failed|manual_intervention"}`
  - `saga_step_retries_total{step}`, `saga_compensations_total{step, outcome="succeeded|failed"}`
  - `saga_manual_intervention_total{step}`, `saga_duration_seconds{outcome}`
  - Existing `outbox_pending_events` across all three services (`order-service`, `inventory-service`, `payment-service`).
- **Proposed Integration Tests (PostgreSQL + Kafka Testcontainers):**
  - End-to-end happy path (`PENDING -> INVENTORY_RESERVED -> PAYMENT_PENDING -> PAID -> CONFIRMED`).
  - Inventory `OUT_OF_STOCK` immediate failure (`PENDING -> FAILED`).
  - Payment `DECLINED` -> `ReleaseInventory` compensation -> `FAILED` with stock restored (`reserved == 0`).
  - Payment `CHARGE_BEFORE_TIMEOUT` (`UNKNOWN`) -> reconciliation -> `PaymentCaptured` -> `CONFIRMED` (and late capture after 15m expiry -> `InventoryConfirmFailed` -> `RefundPayment` -> `FAILED`).
  - Duplicate & out-of-order replies dropped cleanly by `saga_inbox` / `expected_reply`; compensation failure exhaustion -> `MANUAL_INTERVENTION`.
  - Orchestrator restart recovery from durable `saga_state` + `outbox_event`.

---

## 7. Approved Decisions (Locked for Prompt 7.2)

1. **Orchestration Selected (`order-service` as Coordinator):** `order-service` owns the durable `saga_state` workflow, driving `inventory-service` and `payment-service` over the four `orderId`-keyed Kafka topics (`inventory.commands.v1`, `inventory.events.v1`, `payment.commands.v1`, `payment.events.v1`).
2. **Correlated Versioned Contracts (`common`):** All commands and replies use `SagaMessage<T>` (`schemaVersion = 1`) carrying `messageId`, `orderId`, `correlationId`, `causationId`, and deterministic `operationKey` (`reserve:<orderId>`, `confirm:<orderId>`, `release:<orderId>`, `charge:<orderId>`, `refund:<orderId>`).
3. **Atomic Inbox + State + Outbox Transitions:** Every Saga step commits `saga_inbox` (`ON CONFLICT DO NOTHING`), domain state (`orders` + `order_status_history` / `stock_item` / `payment`), `saga_state`, and `outbox_event` in one local PostgreSQL ACID transaction.
4. **Never Finalize Failed Orders While Compensation Is Unresolved:** `orders.status` transitions to terminal `FAILED` **only after** required compensation (`InventoryReleased` or `PaymentRefunded`) is confirmed. Unresolved or exhausted compensations move `saga_state` to `MANUAL_INTERVENTION` without prematurely finalizing `orders.status = FAILED`.
5. **Explicit `UNKNOWN` Payment & Inventory-Expiry Coordination:** `WAITING_PAYMENT` never treats `UNKNOWN` as `DECLINED` or releases stock prematurely; late `PaymentCaptured` after 15-minute reservation expiry flows through `InventoryConfirmFailed(RESERVATION_EXPIRED)` -> `COMPENSATING_PAYMENT` (`RefundPayment`) -> `PaymentRefunded` -> `FAILED`. Late `PaymentCaptured` on an already-`CANCELLED`/`FAILED` order triggers automatic defensive `RefundPayment`.
6. **Bounded Timeout & Crash Recovery:** `saga_state.step_deadline_at` drives bounded `FOR UPDATE SKIP LOCKED` retry/recovery sweeps with exponential backoff and restart-safe outbox delivery via `outbox-starter`.
