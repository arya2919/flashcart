# Phase 6 — Payment Service Design (`p6-payment-design`)

> **Status:** Approved — design decisions locked for Prompt 6.2 implementation.  
> **Service:** `payment-service` (port `8086`, database `payment_db` on PostgreSQL `16.16-alpine`).  
> **Scope:** Payment ledger schema, state machine, concurrent charge protection, split-transaction gateway integration against a **simulated payment gateway only**, reconciliation of `UNKNOWN` and abandoned `INITIATED` payments, idempotent refunds, and `outbox-starter` event publishing (`payment.events.v1`). **No real payment provider integration and no Saga orchestration yet.**

---

## 1. Why Payments Require Split Transactions, Stable Gateway Keys & Reconciliation

Calling an external payment gateway is fundamentally different from updating a local PostgreSQL table because the gateway does **not** participate in our database transaction:

1. **The Ambiguous-Timeout Problem (Risk of Double-Charging):** If `payment-service` sends a charge request and experiences a socket timeout, gateway `503`, or JVM crash before receiving the response, the customer's card **may already have been charged**. Treating a timeout as `DECLINED` and retrying with a fresh key risks **charging the customer twice**. Instead, we persist a **stable deterministic `gateway_idempotency_key`** *before* calling the gateway, transition ambiguous outcomes to **`UNKNOWN`**, and resolve truth via read-only gateway reconciliation.
2. **Never Hold Database Locks Across Network I/O:** Payment gateways routinely take `200 ms–5,000 ms`. Keeping a PostgreSQL transaction open during the gateway call would exhaust HikariCP connections and stall unrelated orders. `payment-service` therefore splits every external operation into **Tx1 (durable claim) -> External Gateway Call (no DB tx) -> Tx2 (optimistic outcome + outbox event)**.
3. **Database Uniqueness as the Ultimate Anti-Double-Charge Guard:** Enforcing `UNIQUE (order_id)` and `UNIQUE (idempotency_key)` on `payment` in PostgreSQL ensures that even under 50 concurrent retries (or accidental caller retries with a new `Idempotency-Key` for the same order), at most **one** charge intent can ever be created for an order.

---

## 2. Data Model (`payment_db` — Flyway Managed, `ddl-auto: validate`)

`payment-service` owns `payment_db` exclusively (strict database-per-service isolation).

### 2.1 `payment`
| Column | Type | Constraints | Purpose |
| :--- | :--- | :--- | :--- |
| `id` | `UUID` | `PRIMARY KEY` | Payment ledger identifier |
| `order_id` | `UUID` | `NOT NULL UNIQUE` | Enforces at most one payment per order; Kafka partition key |
| `amount_cents` | `BIGINT` | `NOT NULL`, `CHECK (amount_cents > 0)` | Authoritative charge amount in integer minor units |
| `currency` | `VARCHAR(3)` | `NOT NULL`, `CHECK (currency ~ '^[A-Z]{3}$')` | ISO-4217 currency code |
| `status` | `VARCHAR(24)` | `NOT NULL`, `CHECK (status IN ('INITIATED','AUTHORIZED','CAPTURED','DECLINED','REFUNDED','UNKNOWN'))` | Current payment lifecycle state |
| `gateway_ref` | `VARCHAR(128)` | `NULL` | External gateway transaction reference once known |
| `gateway_idempotency_key` | `VARCHAR(128)` | `NOT NULL UNIQUE` | Stable deterministic key sent to gateway (`charge:<orderId>`) |
| `idempotency_key` | `VARCHAR(128)` | `NOT NULL UNIQUE` | Caller-supplied HTTP `Idempotency-Key` header |
| `request_fingerprint` | `VARCHAR(64)` | `NOT NULL`, `CHECK (char_length(request_fingerprint) = 64)` | SHA-256 hex of `orderId|amountCents|currency` |
| `attempts` | `INTEGER` | `NOT NULL DEFAULT 0`, `CHECK (attempts >= 0)` | Number of gateway/reconciliation attempts executed |
| `failure_reason` | `VARCHAR(255)` | `NULL` | Decline/error reason for diagnostics & events |
| `last_attempt_at` | `TIMESTAMPTZ` | `NULL` | Timestamp of last gateway call or reconciliation probe |
| `version` | `BIGINT` | `NOT NULL DEFAULT 0`, `CHECK (version >= 0)` | Optimistic concurrency guard on every state transition |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL` | Record creation time (UTC) |
| `updated_at` | `TIMESTAMPTZ` | `NOT NULL` | Last mutation time (UTC) |

**Indexes:**
- `idx_payment_reconcile ON payment (updated_at ASC, id ASC) WHERE status IN ('INITIATED', 'UNKNOWN')` — partial index for bounded `FOR UPDATE SKIP LOCKED` reconciliation sweeps.

### 2.2 `payment_refund` (Independent Refund Ledger)
A refund is an independent external gateway operation with its own caller `Idempotency-Key`, its own `gateway_idempotency_key` (`refund:<paymentId>`), and its own uncertain-outcome recovery lifecycle—without mutating the original charge's `idempotency_key` or `gateway_ref`:

| Column | Type | Constraints | Purpose |
| :--- | :--- | :--- | :--- |
| `id` | `UUID` | `PRIMARY KEY` | Refund operation identifier |
| `payment_id` | `UUID` | `NOT NULL UNIQUE REFERENCES payment(id)` | 1:1 full refund per captured payment in Phase 6 |
| `order_id` | `UUID` | `NOT NULL UNIQUE` | Owning order identifier |
| `amount_cents` | `BIGINT` | `NOT NULL`, `CHECK (amount_cents > 0)` | Refunded minor units (must equal `payment.amount_cents` for full refund) |
| `currency` | `VARCHAR(3)` | `NOT NULL`, `CHECK (currency ~ '^[A-Z]{3}$')` | Must match `payment.currency` |
| `status` | `VARCHAR(24)` | `NOT NULL`, `CHECK (status IN ('INITIATED','COMPLETED','FAILED','UNKNOWN'))` | Refund execution state |
| `idempotency_key` | `VARCHAR(128)` | `NOT NULL UNIQUE` | Independent caller `Idempotency-Key` for refund |
| `gateway_idempotency_key` | `VARCHAR(128)` | `NOT NULL UNIQUE` | Stable deterministic gateway refund key (`refund:<paymentId>`) |
| `gateway_refund_ref` | `VARCHAR(128)` | `NULL` | Gateway refund transaction reference |
| `request_fingerprint` | `VARCHAR(64)` | `NOT NULL`, `CHECK (char_length(request_fingerprint) = 64)` | SHA-256 hex of `paymentId|amountCents|currency` |
| `attempts` | `INTEGER` | `NOT NULL DEFAULT 0`, `CHECK (attempts >= 0)` | Refund attempt / reconciliation count |
| `failure_reason` | `VARCHAR(255)` | `NULL` | Failure reason if gateway rejects refund |
| `version` | `BIGINT` | `NOT NULL DEFAULT 0`, `CHECK (version >= 0)` | Optimistic concurrency guard |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL` | Refund creation time |
| `updated_at` | `TIMESTAMPTZ` | `NOT NULL` | Last mutation time |

**Indexes:**
- `idx_payment_refund_reconcile ON payment_refund (updated_at ASC, id ASC) WHERE status IN ('INITIATED', 'UNKNOWN')`.

### 2.3 `outbox_event` (`outbox-starter` Compatible)
Uses the exact same `outbox_event` schema as `catalog-service` and `order-service` (`id`, `aggregate_type`, `aggregate_id`, `event_type`, `payload JSONB`, `created_at`, `published_at`, partial index `WHERE published_at IS NULL`) so `com.flashcart:outbox-starter` auto-configures the Kafka relay with zero custom relay code.

---

## 3. Payment State Machine

### 3.1 State Diagram

```mermaid
stateDiagram-v2
    [*] --> INITIATED : Tx1 claim (order_id UNIQUE, gateway key saved)

    INITIATED --> AUTHORIZED : Gateway authorizes funds
    INITIATED --> CAPTURED : Gateway captures immediately
    INITIATED --> DECLINED : Gateway definitively declines
    INITIATED --> UNKNOWN : Timeout / 5xx / lost response

    AUTHORIZED --> CAPTURED : Capture succeeds
    AUTHORIZED --> DECLINED : Auth voided / expired
    AUTHORIZED --> UNKNOWN : Capture timeout / ambiguous

    UNKNOWN --> AUTHORIZED : Reconciler confirms auth at gateway
    UNKNOWN --> CAPTURED : Reconciler confirms capture at gateway
    UNKNOWN --> DECLINED : Reconciler confirms decline or not-processed

    CAPTURED --> REFUNDED : Refund completes at gateway

    DECLINED --> [*]
    REFUNDED --> [*]
```

### 3.2 Legal Transitions & Domain Rules
| From | To | Trigger | Outbox Event Emitted (Atomic in Tx2) |
| :--- | :--- | :--- | :--- |
| *(none)* | `INITIATED` | `POST /payments` (Tx1) | *(none — internal intent)* |
| `INITIATED` | `AUTHORIZED` | Gateway returns `AUTHORIZED` | `PaymentAuthorized` |
| `INITIATED` | `CAPTURED` | Gateway returns `CAPTURED` | `PaymentCaptured` |
| `INITIATED` | `DECLINED` | Gateway returns definitive decline | `PaymentDeclined` |
| `INITIATED` | `UNKNOWN` | Gateway timeout / `5xx` / transport error | *(none — awaiting reconciliation)* |
| `AUTHORIZED` | `CAPTURED` | Capture succeeds | `PaymentCaptured` |
| `AUTHORIZED` | `DECLINED` | Authorization voided/expired | `PaymentDeclined` |
| `AUTHORIZED` | `UNKNOWN` | Capture call ambiguous | *(none — awaiting reconciliation)* |
| `UNKNOWN` | `AUTHORIZED` / `CAPTURED` / `DECLINED` | Reconciliation worker resolves gateway truth | `PaymentAuthorized` / `PaymentCaptured` / `PaymentDeclined` |
| `CAPTURED` | `REFUNDED` | `POST /payments/{id}/refund` or refund reconciler completes | `PaymentRefunded` |

- **Domain-Owned Authority:** `PaymentStatus` owns `canTransitionTo(target)`, `assertCanTransitionTo(target)`, and `isTerminal()`.
- **Terminal States:** `DECLINED` and `REFUNDED` are strictly terminal (zero outbound transitions).
- **`UNKNOWN` Is Recoverable:** `UNKNOWN` is never terminal and never emits a premature `PaymentDeclined` event; only authoritative gateway truth transitions it out of `UNKNOWN`.

---

## 4. Concurrent Charge Protection & Split-Transaction Flow

### 4.1 Sequence Diagram: Success & Definitive Decline

```mermaid
sequenceDiagram
    participant C as Caller (Order/Client)
    participant P as PaymentService
    participant DB as payment_db (Postgres)
    participant GW as SimulatedGateway

    C->>P: POST /payments (Idempotency-Key, orderId, amountCents, currency)
    Note over P,DB: Tx1 (short ACID tx - no network I/O)
    P->>DB: INSERT payment (status=INITIATED, gateway_idempotency_key='charge:' + orderId) ON CONFLICT DO NOTHING
    DB-->>P: 1 row inserted (winner) & COMMIT

    Note over P,GW: Outside DB transaction (zero DB locks held)
    P->>GW: charge(gatewayKey='charge:' + orderId, amountCents, currency)

    alt Gateway Captures
        GW-->>P: CAPTURED (gatewayRef='gw_123')
        Note over P,DB: Tx2 (short ACID tx with optimistic version check)
        P->>DB: UPDATE payment SET status='CAPTURED', gateway_ref='gw_123', version=version+1 WHERE id=? AND version=0
        P->>DB: INSERT outbox_event (PaymentCaptured)
        DB-->>P: COMMIT
        P-->>C: 201 Created (status=CAPTURED)
    else Gateway Declines
        GW-->>P: DECLINED (reason='INSUFFICIENT_FUNDS')
        Note over P,DB: Tx2 (short ACID tx)
        P->>DB: UPDATE payment SET status='DECLINED', failure_reason='INSUFFICIENT_FUNDS', version=version+1 WHERE id=? AND version=0
        P->>DB: INSERT outbox_event (PaymentDeclined)
        DB-->>P: COMMIT
        P-->>C: 201 Created / 200 OK (status=DECLINED)
    end
```

### 4.2 Sequence Diagram: Lost Response, Concurrent/Client Retry & Reconciliation

```mermaid
sequenceDiagram
    participant C as Caller (Order/Client)
    participant P as PaymentService
    participant DB as payment_db (Postgres)
    participant GW as SimulatedGateway
    participant R as ReconciliationWorker

    C->>P: POST /payments (Key=K1, orderId=O1, $50)
    P->>DB: Tx1: INSERT payment (INITIATED, gatewayKey='charge:O1') & COMMIT
    P->>GW: charge(gatewayKey='charge:O1', $50)
    Note over GW: Gateway actually captures ($50),<br/>but HTTP response is lost (timeout)
    GW--xP: SocketTimeoutException
    P->>DB: Tx2: UPDATE payment SET status='UNKNOWN', attempts=1, version=1 & COMMIT
    P-->>C: 202 Accepted (status=UNKNOWN, reconciliation pending)

    Note over C,P: Caller retries with same Key=K1 (or concurrent duplicate arrives)
    C->>P: POST /payments (Key=K1, orderId=O1, $50)
    P->>DB: Lookup by (order_id OR idempotency_key) -> fingerprint matches, status=UNKNOWN
    P-->>C: 202 Accepted (status=UNKNOWN - zero duplicate gateway charge!)

    Note over R,GW: Background Reconciliation Sweep (FOR UPDATE SKIP LOCKED)
    R->>DB: TxA: Claim stale INITIATED/UNKNOWN batch & bump lease/last_attempt_at
    R->>GW: lookupCharge(gatewayKey='charge:O1') (outside DB tx)
    GW-->>R: CAPTURED (gatewayRef='gw_999')
    R->>DB: TxB: UPDATE payment SET status='CAPTURED', gateway_ref='gw_999', version=2 WHERE id=? AND version=1
    R->>DB: INSERT outbox_event (PaymentCaptured) & COMMIT

    C->>P: POST /payments (Key=K1, orderId=O1, $50)
    P->>DB: Lookup -> fingerprint matches, status=CAPTURED
    P-->>C: 200 OK (status=CAPTURED, gatewayRef='gw_999')
```

### 4.3 Conflict & Replay Rules
| Incoming Request Condition | HTTP Response | Gateway Called? |
| :--- | :--- | :--- |
| Fresh `orderId` + fresh `Idempotency-Key` | `201 Created` (`CAPTURED`/`AUTHORIZED`/`DECLINED`) or `202 Accepted` (`UNKNOWN`) | Yes (once) |
| Existing `orderId` + same `Idempotency-Key` + same SHA-256 fingerprint, resolved status | `200 OK` (exact original outcome) | **No** |
| Existing `orderId` + same `Idempotency-Key` + same SHA-256 fingerprint, `INITIATED` or `UNKNOWN` | `202 Accepted` (in-flight / pending reconciliation) | **No** |
| Same `Idempotency-Key` with different payload (different `orderId`, `amountCents`, or `currency`) | `409 Conflict` (`IDEMPOTENCY_CONFLICT`) | **No** |
| Same `orderId` with a **different** `Idempotency-Key` | `409 Conflict` (`ORDER_PAYMENT_ALREADY_EXISTS`) | **No** |

---

## 5. Reconciliation of `UNKNOWN` & Abandoned `INITIATED` Payments

1. **Candidate Selection:** Scheduled worker (`@Scheduled`, configurable poll interval, batch size, and stale threshold, e.g., `staleInitiatedSeconds = 30`, controllable `Clock`):
   - Claims rows where `status = 'UNKNOWN'` **OR** (`status = 'INITIATED' AND updated_at <= now - staleThreshold`).
   - Uses bounded batching with `FOR UPDATE SKIP LOCKED` in a short claim transaction (TxA) that advances `last_attempt_at = now` and increments `attempts`, then commits **before** calling the gateway (so no DB lock is ever held during gateway lookups!).
2. **Gateway Resolution (Outside DB Tx):** Calls `gateway.lookupCharge(payment.gatewayIdempotencyKey())`:
   - `CAPTURED` -> TxB transitions `status -> CAPTURED` (optimistic `WHERE id = ? AND version = ?`), stores `gateway_ref`, inserts `PaymentCaptured` into `outbox_event`.
   - `AUTHORIZED` -> TxB transitions `status -> AUTHORIZED`, stores `gateway_ref`, inserts `PaymentAuthorized` into `outbox_event`.
   - `DECLINED` -> TxB transitions `status -> DECLINED`, stores `failure_reason`, inserts `PaymentDeclined` into `outbox_event`.
   - `NOT_FOUND` (request never reached gateway before timeout/crash) -> TxB transitions `status -> DECLINED` with `failure_reason = 'GATEWAY_TIMEOUT_NOT_PROCESSED'` and emits `PaymentDeclined` so `order-service` safely releases inventory rather than causing an unexpected delayed charge.
   - Gateway still unavailable (`5xx`/timeout) -> leaves `status = 'UNKNOWN'` for the next reconciliation sweep and increments `payment_reconciliation_failures_total`.

---

## 6. Idempotent Refunds & Uncertain-Outcome Recovery

- **Endpoint:** `POST /payments/{paymentId}/refund` with mandatory independent `Idempotency-Key` header (e.g., `refund:<orderId>`).
- **Preconditions:** Payment must be in `CAPTURED` state (already `REFUNDED` with matching refund key/fingerprint returns `200 OK` replay; `INITIATED`, `AUTHORIZED`, `DECLINED`, or `UNKNOWN` returns `409 INVALID_PAYMENT_STATE`).
- **Three-Phase Execution:**
  1. **Tx1:** `INSERT INTO payment_refund (status = 'INITIATED', gateway_idempotency_key = 'refund:' + paymentId, idempotency_key, request_fingerprint, ...) ON CONFLICT DO NOTHING`. Duplicate retries replay (`200 OK` if `COMPLETED`, `202 Accepted` if `INITIATED`/`UNKNOWN`) or reject mismatched payloads (`409 IDEMPOTENCY_CONFLICT`).
  2. **Gateway Call (No DB Tx):** `gateway.refund(payment.gatewayRef(), amountCents, currency, refund.gatewayIdempotencyKey())`.
  3. **Tx2:**
     - Gateway confirms `COMPLETED` -> atomically updates `payment_refund` (`COMPLETED`, `gateway_refund_ref`), transitions `payment` (`CAPTURED -> REFUNDED` with optimistic version guard), and inserts `PaymentRefunded` into `outbox_event` -> returns `200 OK`.
     - Gateway definitively rejects -> updates `payment_refund` (`FAILED`, `failure_reason`), leaves `payment` as `CAPTURED` -> returns `422 REFUND_REJECTED`.
     - Gateway times out / `5xx` -> updates `payment_refund` (`UNKNOWN`) -> returns `202 Accepted`. The refund reconciliation sweeper queries `gateway.lookupRefund(refund.gatewayIdempotencyKey())` and completes `CAPTURED -> REFUNDED` + `PaymentRefunded` once confirmed.

---

## 7. Transactional Outbox & Observability (`outbox-starter`)

- **Topic:** `payment.events.v1` (partitioned by `order_id` = `aggregate_id` so all events for one order remain ordered in Kafka).
- **Envelope:** `com.flashcart.common.event.EventEnvelope<T>` (`source = "payment-service"`, `schemaVersion = 1`).
- **Events:** `PaymentAuthorized`, `PaymentCaptured`, `PaymentDeclined`, `PaymentRefunded` (recorded atomically inside Tx2 / reconciliation TxB; relayed by `outbox-starter`).
- **Metrics (`/actuator/health`, `/actuator/prometheus`):**
  - `payment_operations_total{action="charge|refund|get", outcome="captured|authorized|declined|unknown|refunded|replayed|conflict|error"}`
  - `payment_operation_duration_seconds{action}`
  - `payment_reconciliation_resolved_total{outcome="captured|authorized|declined|refunded|failed"}`
  - `outbox_pending_events` & `payment_outbox_published_total` (auto-configured via `outbox-starter`)

---

## 8. Simulated Gateway & Proposed Verification Strategy (Prompt 6.2+)
- **Simulated Gateway (`SimulatedPaymentGateway`):** Deterministic in-memory gateway supporting configurable modes (immediate capture, two-step auth, decline, timeout-after-capture, timeout-before-capture, refund timeout) with idempotent `charge`, `refund`, `lookupCharge`, and `lookupRefund` keyed by `gatewayIdempotencyKey`.
- **Proposed Tests:**
  - Parameterized state-machine tests (`PaymentStatus` legal/illegal edges and terminal immutability).
  - PostgreSQL + Kafka Testcontainers integration tests covering: capture, decline, lost response (`UNKNOWN`) -> reconciliation -> `CAPTURED` + `PaymentCaptured` outbox event, abandoned `INITIATED` crash recovery, 20 concurrent identical `POST /payments` resulting in **exact 1 gateway call**, payload conflicts (`409`), and idempotent refund + refund-timeout reconciliation.

---

## 9. Approved Decisions (Locked for Prompt 6.2)

1. **Stable Gateway Idempotency Keys:** Every charge persists `gateway_idempotency_key = "charge:" + orderId` (and every refund persists `gateway_idempotency_key = "refund:" + paymentId`) in Tx1 *before* calling the gateway, reusing that exact key across retries and reconciliation lookups.
2. **Strict Domain-Owned State Machine:** `PaymentStatus` owns all legal transitions and terminal-state immutability (`DECLINED`, `REFUNDED`), paired with optimistic version checks (`WHERE id = ? AND version = ?`).
3. **Ambiguous Outcomes Are Recoverable `UNKNOWN`, Never Premature `DECLINED`:** Gateway timeouts, `5xx` errors, and lost responses transition to `UNKNOWN` (`202 Accepted`) without emitting a terminal decline event; background reconciliation resolves both `UNKNOWN` and abandoned `INITIATED` (crash-recovery) rows via split transactions (`TxA` claim -> external gateway lookup -> `TxB` outcome + outbox).
4. **Concurrent Charge Protection Without DB Locks Over Network I/O:** PostgreSQL `UNIQUE (order_id)` and `UNIQUE (idempotency_key)` + SHA-256 `request_fingerprint` guarantee at most one gateway charge per order; zero database transactions or locks are held while calling the gateway.
5. **Independent Refund Idempotency:** `payment_refund` tracks refunds with independent caller `Idempotency-Key`s, independent `gateway_idempotency_key`s, payload-conflict detection (`409`), and uncertain-outcome reconciliation (`UNKNOWN -> COMPLETED` atomically transitioning `payment` `CAPTURED -> REFUNDED` + `PaymentRefunded`).
6. **Transactional Outbox Reuse:** `payment-service` reuses `com.flashcart:outbox-starter` (`payment.events.v1`, `outbox_pending_events`) with service-owned `payment_db` and Flyway migrations (`ddl-auto: validate`).
7. **Deferred Scope:** Simulated deterministic gateway only; real payment providers and checkout Saga orchestration remain out of scope for Prompt 6.2.

---

## 10. Phase 6 Closure Summary (Verified Results & Known Limitations)

> **Status:** **Phase 6 Closed** — all 3 checkpoints (`p6-payment-design`, `p6-fake-gateway`, `p6-payment-processing`) implemented and verified against real PostgreSQL `16.16-alpine` and Kafka `apache/kafka:3.9.2` Testcontainers.

### 10.1 Verified Test Results (Reused Passing Run)
- **Command:** `./mvnw -pl payment-service -am verify` -> **`BUILD SUCCESS` in `44.270s`**:
  - `payment-service`: **46/46 passed** (`PaymentStateMachineTest` 37/37, `PaymentProcessingIntegrationTest` 4/4, `SimGatewayIntegrationTest` 4/4, `PaymentServiceApplicationTests` 1/1).
  - `outbox-starter`: **5/5 passed**.
  - Zero `TODO`s in `payment-service/src/`.
- **Full-Reactor Verification:** Deferred to the upcoming Phase 7 Saga integration milestone (no shared parent/starter files changed in Prompt 6.2–6.3).

### 10.2 Verified Financial-Operation Counts, Idempotency & Recovery
- **50 Concurrent Charges (`PaymentProcessingIntegrationTest`):** `1` `201 Created` + `49` intercepted duplicates (`200`/`202`), **exact `1` gateway HTTP request (`sim_gateway_charge.http_attempts == 1`)**, **exact `1` financial charge (`sim_gateway_charge` count `== 1`)**, `payment_duplicate_prevented_total == 49`, and `1` `PaymentCaptured` event published to Kafka `payment.events.v1`.
- **20 Concurrent Gateway-Level Duplicate Charges (`SimGatewayIntegrationTest`):** `1` `201 Created` + `19` `200 OK`, **exact `1` durable financial operation** (`sim_gateway_financial_operations_total == 1`), `20` HTTP attempts (`http_attempts == 20`, `sim_gateway_http_requests_total == 20`).
- **Timeout & Crash Recovery:**
  - `CHARGE_BEFORE_TIMEOUT` committed `CAPTURED` in `sim_gateway_charge` before delaying/returning `504` -> `payment` entered `UNKNOWN` (`202`, `payment_unknown_pending == 1`, zero premature decline) -> leased `FOR UPDATE SKIP LOCKED` reconciliation resolved `UNKNOWN -> CAPTURED` + `1` `PaymentCaptured` outbox event (`payment_unknown_pending == 0`).
  - Abandoned `INITIATED` payment remained untouched before `staleInitiatedSeconds` (`30s`) and was recovered cleanly to `CAPTURED` + `PaymentCaptured` at `+35s` with zero duplicate gateway charges.
  - 4 concurrent virtual-thread reconciliation workers resolved `8` `UNKNOWN` payments in batches of `2` with exact `8` `PaymentCaptured` events and `0` duplicates.
- **Definitive Declines, Conflicts & Uncertain Refunds:**
  - `DECLINE` persisted terminal `DECLINED`; replay returned `200 OK` with **zero** extra gateway calls (`http_attempts == 1`).
  - Payload mismatch returned `409 IDEMPOTENCY_CONFLICT`; different key for same `orderId` returned `409 ORDER_PAYMENT_ALREADY_EXISTS`.
  - `CHARGE_BEFORE_TIMEOUT` refund entered `UNKNOWN` (`202`) -> refund reconciler resolved `COMPLETED`, transitioned `payment` `CAPTURED -> REFUNDED` + `PaymentRefunded` outbox event -> repeated refund replayed `200 OK` with **exact `1` financial refund** in `sim_gateway_refund`.

### 10.3 Implemented Prometheus Metrics ([metrics.md](file:///Users/arya/Desktop/FlashKart/docs/metrics.md))
- `payment_charges_total{result}` (`captured`, `declined`, `unknown`, `replayed`, `conflict`, `error`)
- `payment_duplicate_prevented_total`
- `payment_reconciliation_outcomes_total{type, outcome}`
- `payment_unknown_pending` (Gauge)
- `outbox_pending_events` & `payment_outbox_published_total` (via `outbox-starter`)
- `sim_gateway_http_requests_total` & `sim_gateway_financial_operations_total` (`sim-gateway` profile only)

### 10.4 Known Limitations (Deferred to Phase 7+)
1. **Simulated Gateway Only:** Real payment provider integration and checkout Saga orchestration (`order-service` <-> `inventory-service` <-> `payment-service`) belong to Phase 7.
2. **Full Refunds Only:** `payment_refund` enforces 1:1 full refunds per captured payment; partial refunds require relaxing the unique constraint and tracking cumulative refunded amounts.
3. **Permanent Gateway Outage Escalation:** Unreachable-gateway `UNKNOWN` records keep retrying on each lease cycle and increment `payment_reconciliation_outcomes_total{outcome="failed_retry"}`; adding a max-attempt manual-intervention escalation/alert is a future operational enhancement.
