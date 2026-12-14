# Phase 5 — Order Service Design (`p5-order-design`)

> **Status:** Approved — design decisions locked for Prompt 5.2 implementation.  
> **Service:** `order-service` (port `8085`, database `order_db` on PostgreSQL `16.16-alpine`).  
> **Scope for Initial Implementation:** Authoritative `catalog-service` product/price validation, order persistence, immutable snapshots, user-scoped idempotency, status history, and transactional outbox recording. **Inventory reservation and payment orchestration (saga execution and compensations) are explicitly deferred** to subsequent Phase 5 / Phase 6 checkpoints, while their states, transitions, and compensation contracts are locked here so the schema never requires breaking rewrites.

---

## 1. Why This Architecture?

An e-commerce order is the **immutable financial and legal contract** between a buyer and the storefront. Unlike a shopping cart (ephemeral Redis state that tolerates stale cached prices) or a search index (rebuildable projection), `order-service` must guarantee:

1. **Zero Price Drift or Client Tampering:** Cart caches and browser payloads can be stale or forged. `order-service` ignores client-supplied prices and fetches authoritative prices, SKUs, names, currencies, and `ACTIVE` statuses directly from `catalog-service` at order creation time, freezing them into immutable `order_item` snapshots.
2. **No Distributed Dual-Write Bugs:** Creating an order must persist the order, its line items, its initial status history entry, its idempotency record, and its `OrderCreated` domain event in **one PostgreSQL ACID transaction** (transactional outbox pattern).
3. **Explicit State Machine & Auditability:** When `inventory-service` and `payment-service` join the checkout saga in later checkpoints, every state transition must be validated against an explicit legal-transition graph, guarded by optimistic concurrency (`version`), and recorded in an append-only `order_status_history` audit trail.
4. **No Network I/O Inside Database Transactions:** Outbound HTTP calls to `catalog-service` execute **outside** the PostgreSQL write transaction so slow upstream responses never exhaust HikariCP connections or hold row locks.

---

## 2. Data Model (`order_db` — Flyway Managed, `ddl-auto: validate`)

`order-service` owns `order_db` exclusively (strict database-per-service isolation; zero cross-service table access).

### 2.1 `orders`
| Column | Type | Constraints | Purpose |
| :--- | :--- | :--- | :--- |
| `id` | `UUID` | `PRIMARY KEY` | Stable order identifier & Kafka partition key |
| `user_id` | `VARCHAR(64)` | `NOT NULL`, `btrim(user_id) <> ''` | Trusted user identity from `X-User-Id` |
| `status` | `VARCHAR(32)` | `NOT NULL`, `CHECK (status IN ('PENDING','INVENTORY_RESERVED','PAYMENT_PENDING','PAID','CONFIRMED','CANCELLED','FAILED'))` | Current lifecycle state |
| `total_cents` | `BIGINT` | `NOT NULL`, `CHECK (total_cents >= 0)` | Authoritative sum of `order_item.line_total_cents` in minor units |
| `currency` | `CHAR(3)` | `NOT NULL`, `CHECK (currency ~ '^[A-Z]{3}$')` | Single ISO-4217 currency for the entire order |
| `version` | `BIGINT` | `NOT NULL DEFAULT 0`, `CHECK (version >= 0)` | Optimistic locking & monotonic event version |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL` | Order creation timestamp (UTC) |
| `updated_at` | `TIMESTAMPTZ` | `NOT NULL` | Last state transition timestamp (UTC) |

**Indexes:** `idx_orders_user_created ON orders (user_id, created_at DESC, id DESC)` for keyset/offset user order history queries.

### 2.2 `order_item`
| Column | Type | Constraints | Purpose |
| :--- | :--- | :--- | :--- |
| `id` | `UUID` | `PRIMARY KEY` | Line item identifier |
| `order_id` | `UUID` | `NOT NULL REFERENCES orders(id)` | Owning order |
| `product_id` | `UUID` | `NOT NULL` | Authoritative `catalog-service` product UUID |
| `sku` | `VARCHAR(64)` | `NOT NULL`, `btrim(sku) <> ''` | Immutable SKU snapshot (used by `inventory-service`) |
| `name_snapshot` | `VARCHAR(255)` | `NOT NULL`, `btrim(name_snapshot) <> ''` | Immutable product display name at purchase time |
| `unit_price_cents` | `BIGINT` | `NOT NULL`, `CHECK (unit_price_cents >= 0)` | Immutable unit price in minor units at purchase time |
| `quantity` | `INTEGER` | `NOT NULL`, `CHECK (quantity > 0 AND quantity <= 99)` | Purchased quantity (aligned with cart 1–99 limit) |
| `line_total_cents` | `BIGINT` | `NOT NULL`, `CHECK (line_total_cents = unit_price_cents * quantity)` | Database-enforced arithmetic consistency |

**Constraints & Indexes:**
- `UNIQUE (order_id, product_id)` — prevents duplicate lines for the same product within one order.
- `idx_order_item_order_id ON order_item (order_id)`.

### 2.3 `order_status_history` (Append-Only Audit Log)
| Column | Type | Constraints | Purpose |
| :--- | :--- | :--- | :--- |
| `id` | `UUID` | `PRIMARY KEY` | History entry identifier |
| `order_id` | `UUID` | `NOT NULL REFERENCES orders(id)` | Owning order |
| `previous_status` | `VARCHAR(32)` | `NULL` (only `NULL` on initial creation) | Prior state |
| `new_status` | `VARCHAR(32)` | `NOT NULL` | Resulting state |
| `reason` | `VARCHAR(255)` | `NOT NULL`, `btrim(reason) <> ''` | Human/machine-readable transition reason |
| `changed_by` | `VARCHAR(64)` | `NOT NULL` | Triggering actor (e.g., `USER:<id>`, `ORDER_SERVICE`, `SAGA_ORCHESTRATOR`, `PAYMENT_SERVICE`) |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL` | Transition timestamp (UTC) |

**Indexes:** `idx_order_status_history_order ON order_status_history (order_id, created_at ASC, id ASC)`.

### 2.4 `order_idempotency` (User-Scoped Idempotency)
| Column | Type | Constraints | Purpose |
| :--- | :--- | :--- | :--- |
| `user_id` | `VARCHAR(64)` | `NOT NULL` | Scopes keys per user |
| `idempotency_key` | `VARCHAR(128)` | `NOT NULL` | Client-supplied `Idempotency-Key` header |
| `request_fingerprint` | `CHAR(64)` | `NOT NULL` | SHA-256 hex digest of canonical request payload |
| `order_id` | `UUID` | `NULL REFERENCES orders(id)` | Linked order (populated atomically before commit) |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL` | Claim creation time |
| `expires_at` | `TIMESTAMPTZ` | `NOT NULL` | Retention expiry (default 24h for future cleanup) |

**Constraints:** `PRIMARY KEY (user_id, idempotency_key)`.

### 2.5 `outbox_event` (Transactional Outbox)
Matches FlashCart's established `catalog-service` outbox contract:
| Column | Type | Constraints | Purpose |
| :--- | :--- | :--- | :--- |
| `id` | `UUID` | `PRIMARY KEY` | `EventEnvelope.eventId` |
| `aggregate_type` | `VARCHAR(64)` | `NOT NULL`, `btrim(aggregate_type) <> ''` | `'Order'` |
| `aggregate_id` | `UUID` | `NOT NULL` | `orders.id` (Kafka partition key for per-order ordering) |
| `event_type` | `VARCHAR(64)` | `NOT NULL`, `btrim(event_type) <> ''` | `'OrderCreated'`, `'OrderCancelled'`, etc. |
| `payload` | `JSONB` | `NOT NULL`, `CHECK (jsonb_typeof(payload) = 'object')` | Serialized `EventEnvelope<T>` JSON |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL` | Event creation timestamp |
| `published_at` | `TIMESTAMPTZ` | `NULL` | Populated by outbox relay after Kafka `acks=all` |

**Indexes:** `idx_outbox_event_unpublished ON outbox_event (created_at, id) WHERE published_at IS NULL`.

---

## 3. Order Lifecycle State Machine

### 3.1 State Diagram

```mermaid
stateDiagram-v2
    [*] --> PENDING : POST /orders (catalog validated)

    PENDING --> INVENTORY_RESERVED : Inventory reserved
    PENDING --> CANCELLED : User cancels before reservation
    PENDING --> FAILED : Out of stock / checkout error

    INVENTORY_RESERVED --> PAYMENT_PENDING : Payment initiated
    INVENTORY_RESERVED --> CANCELLED : User cancels (release inventory)
    INVENTORY_RESERVED --> FAILED : Reservation expired / payment init failed

    PAYMENT_PENDING --> PAID : Payment authorized/captured
    PAYMENT_PENDING --> CANCELLED : User cancels (void/refund + release)
    PAYMENT_PENDING --> FAILED : Payment declined / timed out (release)

    PAID --> CONFIRMED : Inventory confirmed
    PAID --> CANCELLED : Post-payment cancel before confirm (refund + release)
    PAID --> FAILED : Confirm failed / expired hold (refund payment)

    CONFIRMED --> [*]
    CANCELLED --> [*]
    FAILED --> [*]
```

### 3.2 Legal Transitions, Actors & Future Compensation Matrix

| From | To | Triggering Actor | Guard / Condition | Future Compensation Required (Deferred) |
| :--- | :--- | :--- | :--- | :--- |
| *(none)* | `PENDING` | `USER` (`POST /orders`) | All products `ACTIVE`, single currency, safe integer totals | None |
| `PENDING` | `INVENTORY_RESERVED` | `SAGA_ORCHESTRATOR` | `POST /inventory/reservations` returns `201`/`200` | None |
| `PENDING` | `CANCELLED` | `USER` (`POST /orders/{id}/cancel`) | Current status is `PENDING` | None (in scope for initial API) |
| `PENDING` | `FAILED` | `SAGA_ORCHESTRATOR` | Inventory `409 OUT_OF_STOCK` or non-retryable error | None |
| `INVENTORY_RESERVED` | `PAYMENT_PENDING` | `SAGA_ORCHESTRATOR` | Payment intent/attempt created in `payment-service` | None |
| `INVENTORY_RESERVED` | `CANCELLED` | `USER` | Before payment initiation | `DELETE /inventory/reservations/{orderId}` |
| `INVENTORY_RESERVED` | `FAILED` | `SAGA_ORCHESTRATOR` / `EXPIRY_EVENT` | Hold expired or payment init failed | `DELETE /inventory/reservations/{orderId}` (idempotent) |
| `PAYMENT_PENDING` | `PAID` | `PAYMENT_SERVICE` (event/callback) | Payment capture/auth succeeded | None |
| `PAYMENT_PENDING` | `FAILED` | `PAYMENT_SERVICE` / `SAGA_ORCHESTRATOR` | Payment declined or timed out | `DELETE /inventory/reservations/{orderId}` |
| `PAYMENT_PENDING` | `CANCELLED` | `USER` | Cancellation while payment in-flight | Void/refund payment if captured + `DELETE /inventory/reservations/{orderId}` |
| `PAID` | `CONFIRMED` | `SAGA_ORCHESTRATOR` | `POST /inventory/reservations/{orderId}/confirm` succeeded | None (order complete) |
| `PAID` | `FAILED` | `SAGA_ORCHESTRATOR` | Inventory confirm rejected (`409 RESERVATION_EXPIRED`) | Refund payment via `payment-service` |
| `PAID` | `CANCELLED` | `USER` / `ADMIN` | Cancel before inventory confirm completes | Refund payment + `DELETE /inventory/reservations/{orderId}` |

### 3.3 Domain-Owned State Transitions, Terminal States & Concurrency Rules
- **Domain-Owned Transition Authority:** The `OrderStatus` domain enum/aggregate (not controllers, repositories, or external callers) is the sole authority for legal transitions (`OrderStatus.assertCanTransitionTo(target)`). Any caller attempting to bypass the domain model is impossible at the service boundary.
- **Terminal States:** `CONFIRMED`, `CANCELLED`, and `FAILED` are strictly terminal—no outbound transitions are permitted.
- **Illegal Transitions:** Any attempt to execute an unlisted transition (e.g., `CONFIRMED -> CANCELLED`, `FAILED -> PAID`, `PENDING -> PAID`) fails with `409 Conflict` (`INVALID_ORDER_TRANSITION`).
- **Idempotent Repeated Cancellation:** Calling cancel on an already-`CANCELLED` order returns `200 OK` (idempotent replay); calling cancel on `CONFIRMED` or `FAILED` returns `409 Conflict`.
- **Optimistic Transition Guard:** Every state mutation executes `UPDATE orders SET status = ?, version = version + 1, updated_at = ? WHERE id = ? AND status = ? AND version = ?`, ensuring concurrent actors (e.g., user cancel vs. payment callback) serialize cleanly without skipping compensation.

### 3.4 Compensation Requirements for Post-Payment Failures (Deferred to Saga Phase)
Once payment has been authorized or captured, `order-service` must never strand customer funds or leak held inventory:

| Failure / Race Scenario | Required Compensation Sequence | Idempotency & Recovery Guarantee |
| :--- | :--- | :--- |
| **`PAID -> FAILED`** (e.g., `POST /inventory/reservations/{orderId}/confirm` fails with `409 RESERVATION_EXPIRED` after late payment) | 1. Transition `PAID -> FAILED` atomically with `order_status_history` + `OrderFailed` outbox event.<br>2. Issue full refund via `payment-service`.<br>3. Issue idempotent `DELETE /inventory/reservations/{orderId}` (no-op if already `EXPIRED`). | Refund request uses deterministic key `refund:<orderId>` so retries never double-refund; repeated failures escalate to manual-intervention DLT/alerting without losing the `order_status_history` audit record. |
| **`PAID -> CANCELLED`** (post-payment cancellation before inventory confirmation completes) | 1. Transition `PAID -> CANCELLED` atomically with `order_status_history` + `OrderCancelled` outbox event.<br>2. Issue full refund via `payment-service` (`refund:<orderId>`).<br>3. Release inventory via `DELETE /inventory/reservations/{orderId}`. | Both refund and inventory release are idempotent and retried asynchronously until acknowledged; order never transitions back to `CONFIRMED`. |
| **`PAYMENT_PENDING -> CANCELLED`** (user cancels while payment capture is in-flight) | 1. Transition `PAYMENT_PENDING -> CANCELLED` and release inventory (`DELETE /inventory/reservations/{orderId}`).<br>2. If a late `PaymentCaptured` callback arrives for a `CANCELLED` order, `order-service` rejects `CANCELLED -> PAID` and automatically triggers an idempotent refund (`refund:<orderId>`). | Prevents silent money capture on a cancelled order when cancellation and payment provider webhooks race. |

---

## 4. Pricing, Currency & Safe Integer Monetary Calculations

1. **Authoritative Catalog Lookup (Current Scope):**
   - `POST /orders` accepts only `items: [{ productId, quantity }]` (no client-trusted prices, names, or SKUs).
   - Reject empty items, `quantity < 1` or `quantity > 99`, >`50` distinct items, or duplicate `productId` entries (`400 Bad Request`).
   - Fetch each distinct `productId` from `catalog-service` (`GET /products/{id}`) with bounded timeouts.
   - Reject missing products (`422 PRODUCT_NOT_FOUND`) and non-`ACTIVE` products (`422 PRODUCT_INACTIVE`).
   - Propagate `catalog-service` outages/timeouts as `503 Service Unavailable` (`CATALOG_UNAVAILABLE`)—never create an order with unverified prices.
2. **Immutable Snapshots:**
   - Copy `sku`, `name` (`name_snapshot`), `priceCents` (`unit_price_cents`), and `currency` from `catalog-service` into `order_item` and `orders`. Subsequent catalog edits never mutate existing orders.
3. **Single-Currency Orders:**
   - All line items in one order must share the exact same ISO-4217 currency from `catalog-service`. If any item has a different currency, reject with `422 MIXED_CURRENCY_ORDER`.
4. **Overflow-Safe Integer Arithmetic:**
   - Never use `float` or `double`. All money uses `long` minor units (`BIGINT` in PostgreSQL).
   - Compute every line total with `Math.multiplyExact(unitPriceCents, (long) quantity)` and accumulate the order total with `Math.addExact(runningTotal, lineTotal)`. Any `ArithmeticException` (overflow) is rejected cleanly with `422 MONETARY_OVERFLOW`.

---

## 5. User-Scoped Idempotency, Request Fingerprinting & Concurrent Retries

### 5.1 Trusted `X-User-Id` Identity & Key Scoping (Consistent with `cart-service`)
- `X-User-Id` header is mandatory on all user-facing order endpoints (non-blank, `<= 64` chars, no control/whitespace characters).
- **Gateway Trust Boundary:** Consistent with `cart-service` ([p3-cart-design.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p3-cart-design.md)), external clients authenticate at `api-gateway` (JWT/session validation); the gateway strips any untrusted client `X-User-Id` header and injects the verified subject before forwarding to `order-service`. Direct network access to port `8085` is restricted to the internal cluster/network in production.
- **Ownership Enforcement:** `GET /orders/{orderId}` and `POST /orders/{orderId}/cancel` enforce `order.userId == X-User-Id` (returning `404 ORDER_NOT_FOUND` for orders belonging to another user so order IDs cannot be enumerated).
- `Idempotency-Key` header is mandatory on `POST /orders` (`1..128` non-whitespace chars).
- Keys are scoped to `(user_id, idempotency_key)` in `order_idempotency` so distinct users never collide and cannot probe each other's orders.

### 5.2 Canonical Request Fingerprint
- Sort items deterministically by `productId ASC` (`UUID.toString()`).
- Build canonical string: `<userId>|<productId1>:<qty1>,<productId2>:<qty2>,...`.
- Compute SHA-256 hex digest (`64` chars). Reordering the same items in a retry produces the identical fingerprint.

### 5.3 Concurrent Retry Protocol (No HTTP I/O Inside DB Transaction)
```text
1. Validate X-User-Id, Idempotency-Key, and request items; compute SHA-256 fingerprint.
2. Fast-path read (outside write tx): lookup (user_id, idempotency_key) in order_idempotency.
   - Found & fingerprint matches & order_id != null -> return 200 OK (existing order; zero catalog calls!).
   - Found & fingerprint differs -> return 409 IDEMPOTENCY_CONFLICT.
3. Call catalog-service (outside DB tx) to validate all products, ACTIVE status, and single currency;
   compute immutable snapshots and overflow-safe totals.
4. Begin single PostgreSQL ACID transaction:
   a. INSERT INTO order_idempotency (user_id, idempotency_key, request_fingerprint, created_at, expires_at)
      VALUES (?, ?, ?, ?, ?) ON CONFLICT (user_id, idempotency_key) DO NOTHING
      - In PostgreSQL READ COMMITTED, concurrent retries with the same (user_id, idempotency_key)
        block on the unique index until the winner commits or rolls back.
      - If rowsAffected == 0 (lost race): re-read order_idempotency ->
        exact fingerprint match -> load & return existing order (200 OK);
        fingerprint mismatch -> throw 409 IDEMPOTENCY_CONFLICT.
   b. INSERT INTO orders (status = 'PENDING', version = 0, ...)
   c. Batch INSERT INTO order_item (...)
   d. INSERT INTO order_status_history (previous_status = NULL, new_status = 'PENDING', ...)
   e. INSERT INTO outbox_event (aggregate_type = 'Order', event_type = 'OrderCreated', payload = EventEnvelope JSON)
   f. UPDATE order_idempotency SET order_id = ? WHERE user_id = ? AND idempotency_key = ?
5. Commit transaction -> return 201 Created with full order response.
```
Because step 4a–4f runs in **one ACID transaction**, a crash or rollback leaves zero orphan orders, zero orphan idempotency claims, and zero unpublished phantom outbox events.

---

## 6. Atomic Persistence & Outbox Contract

- **Topic (for future relay):** `order.events.v1`, partitioned by `orders.id` (`aggregate_id`).
- **Envelope:** Standard `com.flashcart.common.event.EventEnvelope<T>` (`eventId`, `eventType`, `source = "order-service"`, `occurredAt`, `payload`).
- **Initial Events Recorded Atomically:**
  - `OrderCreated` (on `POST /orders` -> `PENDING`): includes `orderId`, `userId`, `status`, `currency`, `totalCents`, `version`, and immutable item snapshots (`productId`, `sku`, `nameSnapshot`, `unitPriceCents`, `quantity`).
  - `OrderCancelled` (on `POST /orders/{id}/cancel` -> `CANCELLED`): includes `orderId`, `userId`, `previousStatus`, `newStatus`, `reason`, `version`.
- **Outbox Relay:** Uses the same `FOR UPDATE SKIP LOCKED` pattern proven in `catalog-service` and `inventory-service` (Kafka publishing can be wired in the implementation checkpoint or alongside saga integration).

---

## 7. API Surface (Initial Scope) & Observability

| Method & Path | Headers | Behavior |
| :--- | :--- | :--- |
| `POST /orders` | `X-User-Id`, `Idempotency-Key` | Validates products via `catalog-service`, creates `PENDING` order atomically (`201 Created` fresh / `200 OK` idempotent replay / `409` conflict / `422` invalid item or mixed currency / `503` catalog down). |
| `GET /orders/{orderId}` | `X-User-Id` | Returns order details, immutable items, and status history (`404` if missing or owned by another user). |
| `GET /orders?page=&size=` | `X-User-Id` | Paginated list of the user's orders (`created_at DESC, id DESC`, `size` capped at `100`). |
| `POST /orders/{orderId}/cancel` | `X-User-Id` | Transitions `PENDING -> CANCELLED` atomically with history + `OrderCancelled` outbox event (`200 OK`, idempotent if already `CANCELLED`, `409` for non-cancellable states). |

**Metrics (`/actuator/health`, `/actuator/prometheus`):**
- `order_operations_total{action="create|cancel|get", outcome="success|replayed|conflict|validation_error|catalog_error|error"}`
- `order_operation_duration_seconds{action}`
- `order_state_transitions_total{from, to}`

---

## 8. Proposed Verification Strategy (For Prompt 5.2+)
- **Unit Tests:** State-machine transition matrix (every legal and illegal edge), SHA-256 canonical fingerprinting, overflow-safe monetary arithmetic (`Math.multiplyExact` / `Math.addExact`), single-currency validation.
- **PostgreSQL `16.16-alpine` Testcontainers + WireMock (`catalog-service`):**
  - Flyway schema + DB `CHECK` and `UNIQUE` constraint enforcement.
  - Authoritative catalog price snapshot creation (verifying subsequent catalog price changes do not affect existing orders).
  - Rejection of unknown product (`422`), inactive product (`422`), mixed currencies (`422`), and catalog outage (`503`).
  - Atomic persistence verification (`orders`, `order_item`, `order_status_history`, `order_idempotency`, `outbox_event` all committed together; rollback leaves all 5 tables clean).
  - User-scoped idempotency: same key across two different users creates two distinct orders; 20 concurrent virtual-thread retries for the same `(userId, Idempotency-Key)` create **exact 1 order** (`1` `201 Created` + `19` `200 OK`); payload mismatch returns `409 IDEMPOTENCY_CONFLICT`.
  - State transition & cancel idempotency + Actuator/Prometheus verification.

---

## 9. Approved Decisions (Locked for Prompt 5.2)

1. **Domain-Owned State Machine:** `OrderStatus` enforces all legal transitions and terminal-state immutability (`CONFIRMED`, `CANCELLED`, `FAILED`), paired with optimistic version checks (`WHERE id = ? AND status = ? AND version = ?`) and append-only `order_status_history`.
2. **Trusted `X-User-Id` Identity:** Consistent with `cart-service`, `X-User-Id` is required on all user-facing order endpoints, enforces strict order ownership, and scopes idempotency keys via `PRIMARY KEY (user_id, idempotency_key)`.
3. **Immutable Snapshots & Single-Currency Safety:** `order-service` validates all items against `catalog-service` outside DB transactions, freezes `sku`, `name_snapshot`, and `unit_price_cents`, enforces a single ISO-4217 currency per order, and computes totals with overflow-safe `long` arithmetic (`Math.multiplyExact` / `Math.addExact`).
4. **Atomic Persistence:** `order_idempotency`, `orders`, `order_item`, `order_status_history`, and `outbox_event` commit atomically in one PostgreSQL ACID transaction.
5. **Post-Payment Compensation Contract:** Failures or cancellations after payment (`PAID -> FAILED`, `PAID -> CANCELLED`, late capture on `CANCELLED`) require deterministic idempotent refunds (`refund:<orderId>`) and idempotent inventory release (`DELETE /inventory/reservations/{orderId}`), implemented when saga orchestration is introduced in later checkpoints.
6. **Deferred Scope:** Inventory reservation and payment orchestration remain out of scope for Prompt 5.2 (catalog price validation and order persistence only).

---

## 10. Phase 5 Closure Summary (Verified Results & Known Limitations)

> **Status:** **Phase 5 Closed** — all 3 checkpoints (`p5-order-design`, `p5-order-api`, `p5-outbox-starter`) implemented and verified across the full 10-module Maven reactor.

### 10.1 Full-Reactor Verification Results (Reused Passing Run)
- **Command:** `./mvnw verify` -> **`BUILD SUCCESS` in `05:30 min`** across all 10 modules (`flashcart-parent`, `common`, `outbox-starter` 5/5, `api-gateway`, `catalog-service` all existing tests unchanged & green, `search-service`, `cart-service`, `inventory-service` 20/20, `order-service` 61/61, `payment-service` 1/1).
- **Code Hygiene:** Zero `TODO`s across `order-service/src/`, `outbox-starter/src/`, and `catalog-service/src/main/java/com/flashcart/catalog/outbox/`.

### 10.2 Verified Invariants & Architecture Outcomes
- **Domain State Machine:** Exhaustive 50-case `@ParameterizedTest` (`OrderStateMachineTest`) verified all 12 legal transitions, all 37 illegal transitions (`409 INVALID_ORDER_TRANSITION`), terminal-state immutability (`CONFIRMED`, `CANCELLED`, `FAILED`), version increment, and append-only history creation. No public state-transition endpoints exposed yet.
- **Ownership & Monetary Safety:** Trusted `X-User-Id` enforced on `POST /orders`, `GET /orders/{id}` (`404` on cross-user access), and `GET /orders?page=&size=`. Direct `catalog-service` validation rejects price/currency drift (`409 PRICE_MISMATCH` / `409 CURRENCY_MISMATCH`), unavailable products (`422 PRODUCT_NOT_FOUND` / `422 PRODUCT_INACTIVE`), mixed currencies (`422 MIXED_CURRENCY_ORDER`), and integer overflow (`422 MONETARY_OVERFLOW` via `Math.multiplyExact` / `Math.addExact`), freezing immutable snapshots in `order_item`.
- **Transactional Idempotency & Concurrency:** Fast-path `order_idempotency` check replays (`200 OK`) and detects payload conflicts (`409 IDEMPOTENCY_CONFLICT`) with **zero** calls to `catalog-service`. Under **20 concurrent identical `POST /orders`** virtual threads, PostgreSQL `ON CONFLICT (user_id, idempotency_key) DO NOTHING` produced **exact `1` `201 Created` + `19` `200 OK`** and **exact `1` row** across `orders`, `order_item`, `order_status_history`, `order_idempotency`, and `outbox_event`.
- **Atomic Rollback:** PostgreSQL `BEFORE INSERT` trigger fault on `outbox_event` rolled back all 5 tables cleanly (`0` rows left in every table).
- **Reusable `outbox-starter` & Catalog Compatibility:** Extracted `OutboxAutoConfiguration` (with explicit `afterName` ordering), `JdbcOutboxStore` (`FOR UPDATE SKIP LOCKED`), `OutboxRelayProcessor`, `OutboxRelayMetrics` (`outbox_pending_events`), and `OutboxRelayPollingScheduler`. `catalog-service` preserved 100% of event contracts (`catalog.product.v1`), headers, metrics (`catalog_outbox_*` + `outbox_pending_events`), and tests unchanged; `order-service` verified end-to-end `order.events.v1` publishing, 2-worker concurrent `SKIP LOCKED` claims on 10 orders, and broker-outage recovery preserving stable `eventId`s.

### 10.3 Known Limitations (Deferred to Phase 6+)
1. **Saga Orchestration & Public Cancellation Deferred:** Inventory reservation, payment authorization/capture, post-payment refunds, and `POST /orders/{id}/cancel` will be wired when `payment-service` and checkout saga orchestration are implemented in Phase 6.
2. **Sequential Catalog Lookups:** `CatalogClient` validates each distinct product sequentially (`GET /products/{id}`); acceptable for typical baskets (<= 50 items), with batch lookup or bounded parallel fan-out available as a future optimization.
3. **Default Topic Auto-Creation Only:** `outbox-starter` auto-creates `flashcart.outbox.topic.name`; additional per-`eventType` topics configured in `flashcart.outbox.topics.*` must be provisioned separately if used.
