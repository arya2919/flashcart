# Phase 4 — Inventory Service & Anti-Oversell Design (`p4-inventory-design`)

> **Status:** Approved (Locked for Prompt 4.2) — ready for implementation.  
> **Selected Strategy:** **Strategy A — Conditional `UPDATE` in `sku ASC` order** (primary stock reservation strategy); Pessimistic Locking (`SELECT ... FOR UPDATE`) and Optimistic Locking (`@Version` + retries) preserved for benchmarking/comparison only.  
> **Scope:** Design only (`inventory-service` on port `8084`, PostgreSQL 16 `inventory_db` owned by `inventory_user`).  
> **Core Invariant:** Never oversell under concurrent flash-sale contention: `0 <= reserved <= on_hand` must hold at every committed transaction boundary.

---

## Why Inventory Needs Strict ACID Concurrency Control

Unlike `cart-service` (ephemeral Redis state) or `search-service` (eventual Elasticsearch projection), `inventory-service` guards **scarce physical stock**. If 100 shoppers simultaneously try to buy the last 10 units of a flash-sale SKU, eventual consistency or non-atomic read-modify-write logic will oversell stock and force painful post-payment order cancellations.

Therefore, `inventory-service` owns a dedicated PostgreSQL 16 database (`inventory_db`) managed via Flyway (`spring.jpa.hibernate.ddl-auto=validate`), enforcing invariants both at the **database constraint layer** and via **serialized row-level concurrency control**.

---

## 1. Data Model & Database Constraints (Flyway `V1`)

### 1.1 `stock_item` Table

| Column | Type | Constraints | Purpose |
| :--- | :--- | :--- | :--- |
| `sku` | `VARCHAR(64)` | `PRIMARY KEY` | Canonical SKU identifier (unique per product, matching `catalog-service`). |
| `on_hand` | `INTEGER` | `NOT NULL`, `CHECK (on_hand >= 0)` | Total physical units currently in stock (includes held units until confirmed). |
| `reserved` | `INTEGER` | `NOT NULL`, `CHECK (reserved >= 0)` | Units currently held by active `HELD` reservations. |
| `version` | `BIGINT` | `NOT NULL DEFAULT 0` | Monotonic version incremented on every stock mutation (observability / audit / optimistic option). |
| `updated_at` | `TIMESTAMPTZ` | `NOT NULL` | Last mutation timestamp (UTC). |

**Database-Enforced Anti-Oversell Constraints:**
```sql
CONSTRAINT chk_stock_item_on_hand_non_negative CHECK (on_hand >= 0),
CONSTRAINT chk_stock_item_reserved_non_negative CHECK (reserved >= 0),
CONSTRAINT chk_stock_item_reserved_lte_on_hand CHECK (reserved <= on_hand)
```
> **Why `available` is derived (`on_hand - reserved`) rather than stored:** Storing a third `available` column risks drift if any code path forgets to update all three columns together. Computing `available = on_hand - reserved` with `CHECK (0 <= reserved AND reserved <= on_hand)` guarantees consistency at the PostgreSQL storage layer.

### 1.2 `reservation` Table

| Column | Type | Constraints | Purpose |
| :--- | :--- | :--- | :--- |
| `id` | `UUID` | `PRIMARY KEY` | Unique reservation line identifier. |
| `order_id` | `UUID` | `NOT NULL` | Owning order identifier from `order-service`. |
| `sku` | `VARCHAR(64)` | `NOT NULL`, `REFERENCES stock_item(sku)` | Reserved SKU (FK within `inventory_db`). |
| `quantity` | `INTEGER` | `NOT NULL`, `CHECK (quantity > 0)` | Strictly positive reserved quantity. |
| `status` | `VARCHAR(16)` | `NOT NULL`, `CHECK (status IN ('HELD','CONFIRMED','RELEASED','EXPIRED'))` | Current reservation lifecycle state. |
| `expires_at` | `TIMESTAMPTZ` | `NOT NULL` | Hold deadline (`created_at + 15 minutes`). |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL` | Creation timestamp (UTC). |
| `updated_at` | `TIMESTAMPTZ` | `NOT NULL` | Last transition timestamp (UTC). |

**Uniqueness & Performance Indexes:**
```sql
CONSTRAINT uq_reservation_order_sku UNIQUE (order_id, sku),
CONSTRAINT chk_reservation_quantity_positive CHECK (quantity > 0),
CONSTRAINT chk_reservation_status CHECK (status IN ('HELD', 'CONFIRMED', 'RELEASED', 'EXPIRED'))
```
- `CREATE INDEX idx_reservation_order_id ON reservation (order_id);` — fast order-level lookup for `CONFIRM`, `RELEASE`, and `GET`.
- `CREATE INDEX idx_reservation_held_expires_at ON reservation (expires_at, id) WHERE status = 'HELD';` — tiny partial index covering **only** active holds so the 15-minute expiry sweeper stays `O(expired)` even with millions of historical `CONFIRMED`/`EXPIRED` rows.

### 1.3 `reservation_order` Table (Order-Level Idempotency & Fingerprinting)

| Column | Type | Constraints | Purpose |
| :--- | :--- | :--- | :--- |
| `order_id` | `UUID` | `PRIMARY KEY` | One canonical reservation request per `order_id`. |
| `idempotency_key` | `VARCHAR(128)` | `NOT NULL`, `UNIQUE` | Enforces `Idempotency-Key` header uniqueness (`AGENTS.md`). |
| `request_fingerprint` | `VARCHAR(64)` | `NOT NULL` | SHA-256 of canonical `orderId + sorted(sku:quantity)` payload. |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL` | First claim timestamp (UTC). |

---

## 2. Reservation State Machine & Stock Accounting

```mermaid
stateDiagram-v2
    [*] --> HELD : Reserve (reserved += qty, expires_at = now + 15m)
    HELD --> CONFIRMED : Confirm before expiry (on_hand -= qty, reserved -= qty)
    HELD --> RELEASED : Release / Order cancelled (reserved -= qty)
    HELD --> EXPIRED : 15m TTL elapsed / Sweeper (reserved -= qty)
    CONFIRMED --> [*]
    RELEASED --> [*]
    EXPIRED --> [*]
```

### Exact Stock Accounting Matrix

| Transition | Trigger | Guard Condition | `on_hand` | `reserved` | `available` (`on_hand - reserved`) |
| :--- | :--- | :--- | :---: | :---: | :---: |
| `(none) -> HELD` | `POST /inventory/reservations` | `on_hand - reserved >= qty` | `0` | `+qty` | `-qty` |
| `HELD -> CONFIRMED` | `POST /inventory/reservations/{orderId}/confirm` | `status == 'HELD'` AND `now() < expires_at` | `-qty` | `-qty` | `0` (already held) |
| `HELD -> RELEASED` | `POST /inventory/reservations/{orderId}/release` | `status == 'HELD'` | `0` | `-qty` | `+qty` |
| `HELD -> EXPIRED` | Expiry sweeper (or lazy expiry on stale confirm) | `status == 'HELD'` AND `now() >= expires_at` | `0` | `-qty` | `+qty` |

### Terminal & Invalid Transition Semantics
- **Idempotent repeats:**
  - `CONFIRM` on an already-`CONFIRMED` order -> `200 OK` (no-op).
  - `RELEASE` on an already-`RELEASED` or `EXPIRED` order -> `200 OK` (no-op; stock is already free).
- **Illegal transitions (`409 Conflict`):**
  - `CONFIRM` on `EXPIRED` (`RESERVATION_EXPIRED`) or `RELEASED` (`RESERVATION_ALREADY_RELEASED`).
  - `RELEASE` on `CONFIRMED` (`RESERVATION_ALREADY_CONFIRMED` — post-fulfillment returns are a separate restock/refund workflow).
- **Conservation Invariant:** At every committed transaction boundary, `stock_item.reserved == SUM(reservation.quantity WHERE sku = stock_item.sku AND status = 'HELD')`.

---

## 3. Order-Level Idempotency, Multi-Item Atomicity & Deterministic Lock Ordering

### 3.1 Order-Level Idempotency & Request Fingerprinting
- Every `POST /inventory/reservations` carries `orderId`, `items: [{sku, quantity}]`, and an `Idempotency-Key` header.
- **Canonicalization:** Reject empty item lists, non-positive quantities, or duplicate SKUs within the same request (`400 Bad Request`). Sort items by `sku ASC` and compute `fingerprint = SHA-256(orderId + "|" + sku1:qty1 + "," + sku2:qty2 + ...)`.
- **Single-Transaction Claim (`reservation_order`):**
  1. Look up existing `reservation_order` by `order_id` OR `idempotency_key`.
  2. If found with **same `order_id`, `idempotency_key`, and `request_fingerprint`** -> return existing `reservation` rows (`200 OK` replay, zero stock double-reservation).
  3. If found with **mismatched `request_fingerprint`** (or same `idempotency_key` reused for a different `order_id`) -> return **`409 Conflict`** (`IDEMPOTENCY_CONFLICT`).
  4. If fresh -> `INSERT INTO reservation_order (...)` inside the **same PostgreSQL ACID transaction** as the stock updates and `reservation` row inserts. If two identical concurrent requests race, PostgreSQL's `PRIMARY KEY` / `UNIQUE` constraint aborts the loser cleanly, which re-reads and returns the winner's idempotent result!

### 3.2 Multi-Item Atomicity & Deterministic Lock Ordering
- **All-or-Nothing Atomicity:** All items in an order are reserved inside **one `@Transactional` boundary**. If Item 1 (`SKU-A`) succeeds and Item 2 (`SKU-B`) has insufficient stock, PostgreSQL rolls back the entire transaction (`409 Conflict`, `INSUFFICIENT_STOCK`), leaving zero orphaned holds.
- **Deadlock Prevention (Total Lock Order):**
  - Suppose Order 1 requests `[SKU-B, SKU-A]` while Order 2 requests `[SKU-A, SKU-B]`. Locking in request order causes a classic AB/BA deadlock (`SQLSTATE 40P01`).
  - **Rule:** Every multi-SKU operation (`RESERVE`, `CONFIRM`, `RELEASE`, and batch `EXPIRE`) sorts all target SKUs **lexicographically ascending (`sku ASC`)** before locking or updating `stock_item` rows. A global total order eliminates circular waits mathematically.

---

## 4. Initial Stock Provisioning & SKU Ownership

- **Ownership Boundary (Strict Service Isolation):**
  - `catalog-service` owns product identity, SKU uniqueness, metadata, price, and `ACTIVE`/`INACTIVE` status in `catalog_db`.
  - `inventory-service` owns stock levels (`on_hand`, `reserved`) and reservations keyed by `sku` in `inventory_db`. `inventory-service` **never** queries `catalog_db`.
- **Provisioning Channels:**
  1. **Admin/Warehouse Stock API (Primary for Phase 4):**
     - `PUT /inventory/stock/{sku}` (with `Idempotency-Key` or naturally idempotent absolute `onHand` set): upserts `stock_item` (`on_hand = :onHand`, `reserved = 0` on create; on update enforces `on_hand >= reserved`, returning `409 Conflict` if attempting to lower `on_hand` below currently reserved units).
     - `POST /inventory/stock/{sku}/adjust` (with `Idempotency-Key`): atomic delta adjustment (`+delta` restock or `-delta` shrinkage, enforcing `on_hand + delta >= reserved`).
     - `GET /inventory/stock/{sku}` (and batch `GET /inventory/stock?skus=...`): returns `sku`, `onHand`, `reserved`, `available`, `version`, `updatedAt`.
  2. **Event-Driven Zero-Stock Initialization (Optional/Follow-Up):** Consuming `ProductCreated` on `catalog.product.v1` with `INSERT ... VALUES (:sku, 0, 0, 0, now()) ON CONFLICT (sku) DO NOTHING` automatically seeds zero-stock rows for new catalog SKUs without coupling write paths.
- **Unknown SKU on Reserve:** Attempting to reserve an unprovisioned SKU returns `404 Not Found` (`SKU_NOT_FOUND`).

---

## 5. 15-Minute Expiry & Confirm / Release / Expiry Race Protection

### 5.1 Scheduled Expiry Sweeper (`FOR UPDATE SKIP LOCKED`)
- A scheduled background job (`@Scheduled(fixedDelayString = "${flashcart.inventory.expiry.poll-interval-ms:15000}")`) claims expired `HELD` reservations in bounded batches (e.g., `batchSize = 100`):
  ```sql
  SELECT id, order_id, sku, quantity
  FROM reservation
  WHERE status = 'HELD' AND expires_at <= now()
  ORDER BY sku ASC, id ASC
  LIMIT :batchSize
  FOR UPDATE SKIP LOCKED
  ```
- **Multi-Instance Safety:** `FOR UPDATE SKIP LOCKED` ensures multiple `inventory-service` instances never process the same expired rows or block each other.
- **Batch Processing:** Inside the same transaction, the sweeper transitions each claimed row `HELD -> EXPIRED` (`WHERE id = :id AND status = 'HELD'`) and aggregates released quantities per `sku` in **`sku ASC` order**, executing `UPDATE stock_item SET reserved = reserved - :totalQty, version = version + 1, updated_at = now() WHERE sku = :sku`.

### 5.2 Confirm / Release / Expiry Race Protection
Every state transition (`CONFIRM`, `RELEASE`, `EXPIRE`) follows the **same lock acquisition order** (`reservation` rows ordered by `sku ASC, id ASC` FIRST -> `stock_item` rows ordered by `sku ASC` SECOND), making deadlocks impossible and serializing competing transitions on the exact same `reservation` row:

| Race Scenario | What Happens Safely |
| :--- | :--- |
| **`CONFIRM` vs. `EXPIRE` (before `expires_at`)** | `CONFIRM` locks `reservation` rows (`FOR UPDATE`), verifies `status == 'HELD'` and `now() < expires_at`, transitions to `CONFIRMED`, deducts `on_hand` & `reserved`, commits. Sweeper (`SKIP LOCKED`) skips locked rows and never touches `CONFIRMED` rows. |
| **`EXPIRE` locks row 1ms before `CONFIRM`** | Sweeper transitions `HELD -> EXPIRED`, decrements `reserved`, commits. `CONFIRM` acquires lock after commit, observes `status == 'EXPIRED'`, and returns **`409 Conflict` (`RESERVATION_EXPIRED`)** so `order-service` aborts/refunds payment. |
| **`CONFIRM` arrives after `expires_at` before sweeper runs** | `CONFIRM` enforces strict expiry (`if (!now.isBefore(res.expiresAt()))` -> reject with **`409 RESERVATION_EXPIRED`**). Expired holds can **never** be confirmed regardless of sweeper poll interval. |
| **`RELEASE` vs. `EXPIRE` simultaneously** | First transaction locks `reservation` row and transitions `HELD -> RELEASED` (or `EXPIRED`), decrementing `reserved` **once**. Second transaction observes a terminal state and returns idempotently (or skips via `SKIP LOCKED`) — **zero double-release**! |

---

## 6. Concurrency Strategy Comparison (Hot-SKU Contention) & Recommendation

Consider a flash sale where **100 concurrent shoppers** attempt to reserve 1 unit each of a single hot SKU with `on_hand = 10`:

| Criterion | A. Conditional `UPDATE` (**Recommended**) | B. Pessimistic Locking (`SELECT ... FOR UPDATE`) | C. Optimistic Locking (`@Version` + Retries) |
| :--- | :--- | :--- | :--- |
| **SQL Pattern** | `UPDATE stock_item SET reserved = reserved + :qty, version = version + 1 WHERE sku = :sku AND on_hand - reserved >= :qty` | `SELECT * FROM stock_item WHERE sku IN (:skus) ORDER BY sku ASC FOR UPDATE` -> check -> `UPDATE` | `SELECT *` -> check -> `UPDATE ... WHERE sku = :sku AND version = :v` -> retry on `0` rows |
| **Hot-SKU Behavior (100 concurrent -> 10 units)** | **Optimal:** PostgreSQL serializes the 100 updates on the row lock in microseconds. First 10 return `rowsAffected=1`, remaining 90 return `rowsAffected=0` immediately. **Zero retries.** | **Strong:** First 10 lock, check, update, commit; remaining 90 lock, see `available=0`, fail fast. **Zero retries**, slightly longer lock hold due to extra `SELECT` round-trip. | **Poor (Retry Storm):** All 100 read `version=0`. 1 succeeds, 99 fail and retry -> 98 fail and retry (`O(N^2)` wasted queries). Tail latency spikes and legitimate buyers fail after max retries while stock remains! |
| **Cold-SKU Throughput** | Excellent (1 SQL statement per SKU). | Good (2 SQL statements: `SELECT FOR UPDATE` + `UPDATE`). | Excellent (no lock wait). |
| **Multi-SKU Deadlock Safety** | Deadlock-free when updates execute in `sku ASC` order. | Deadlock-free when `FOR UPDATE` locks rows in `sku ASC` order. | No row-lock deadlocks, but high abort rate if any SKU in the basket is hot. |
| **Distinguishing `SKU_NOT_FOUND` vs. `INSUFFICIENT_STOCK`** | On `rowsAffected == 0`, one cheap `SELECT` checks whether the SKU exists (only on failure path!). | Known immediately from the `SELECT FOR UPDATE` result set. | Known immediately from the initial `SELECT`. |
| **DB Connection Pool Pressure** | Minimal (shortest possible lock-hold duration; no external I/O in tx). | Low-to-moderate (must never do external I/O inside tx). | High under hot-SKU retries (threads spin retrying). |

### Recommendation: **Strategy A — Conditional `UPDATE` (with `sku ASC` ordering)**

**Why Strategy A is recommended for FlashCart:**
1. **Best hot-SKU performance:** Minimizes row-lock duration to a single atomic `UPDATE` statement per SKU with **zero application retries** (`O(N)` work instead of `O(N^2)`).
2. **Defense-in-depth:** Combines the atomic `WHERE on_hand - reserved >= :qty` guard with PostgreSQL's `CHECK (0 <= reserved AND reserved <= on_hand)` constraint, `UNIQUE (order_id, sku)`, and `sku ASC` deterministic ordering.
3. **Clean failure diagnostics:** Only when `rowsAffected == 0` does `inventory-service` check existence to return `404 SKU_NOT_FOUND` vs. `409 INSUFFICIENT_STOCK` and roll back the multi-item transaction.

*(Note: **Strategy B — Pessimistic `SELECT ... FOR UPDATE`** is a solid alternative if you prefer JPA entity-level readability over JPQL/JDBC conditional updates; **Strategy C — Optimistic Locking** is explicitly **not** recommended for hot-SKU inventory reservations.)*

---

## 7. Observability & Proposed Integration Tests

- **Actuator & Micrometer (`/actuator/health`, `/actuator/prometheus`):**
  - `inventory.reservations.total{action="reserve|confirm|release|expire", outcome="success|insufficient_stock|conflict|expired|not_found"}`
  - `inventory.reservation.duration{action="..."}` (Timer)
  - `inventory.expiry.swept.total` (Counter)
- **Proposed Testcontainers Suite (Real PostgreSQL `16.16-alpine`):**
  1. Flyway migration + DB constraint enforcement (`reserved > on_hand`, `on_hand < 0`, `quantity <= 0`, duplicate `(order_id, sku)` all rejected by Postgres).
  2. **Hot-SKU flash-sale concurrency test:** 100 concurrent threads reserving 1 unit each from a SKU with `on_hand = 10` -> **exact `10` succeed, `90` get `409 INSUFFICIENT_STOCK`, `reserved == 10`, zero oversell**.
  3. **Multi-item deadlock & atomicity test:** Concurrent orders requesting `[SKU-A, SKU-B]` and `[SKU-B, SKU-A]` -> zero deadlocks, and insufficient stock on `SKU-B` rolls back `SKU-A` completely.
  4. Order-level idempotency replay (`200 OK`) and fingerprint mismatch (`409 IDEMPOTENCY_CONFLICT`).
  5. Full lifecycle accounting (`HELD -> CONFIRMED`, `HELD -> RELEASED`, `HELD -> EXPIRED`) + strict confirm-vs-expiry race protection (confirming an expired hold returns `409 RESERVATION_EXPIRED`, sweeper never double-releases).

---

## 8. Approved Decisions (Locked for Prompt 4.2)

1. **Primary Reservation Strategy:** Approved — **Strategy A (Conditional `UPDATE` in `sku ASC` order)** is the sole production stock reservation strategy.
2. **Benchmarking-Only Strategies:** **Strategy B (Pessimistic `SELECT ... FOR UPDATE`)** and **Strategy C (Optimistic `@Version` + retries)** are preserved strictly for hot-SKU benchmarking and comparison (never used as the primary reservation path).
3. **Locked Invariants:**
   - Database-enforced `0 <= reserved <= on_hand`, `quantity > 0`, and `UNIQUE (order_id, sku)` via Flyway (`ddl-auto=validate`).
   - Order-level idempotency (`reservation_order`) with SHA-256 request fingerprinting (`200 OK` replay on match, `409 IDEMPOTENCY_CONFLICT` on mismatch).
   - All-or-nothing multi-item ACID transactions with deterministic `sku ASC` lock ordering.
   - Safe unidirectional terminal transitions (`HELD -> CONFIRMED | RELEASED | EXPIRED`), `FOR UPDATE SKIP LOCKED` 15-minute expiry sweeper, and strict `now() < expires_at` validation on `CONFIRM`.

---

## 9. Phase 4 Closure Summary (Verified Results & Known Limitations)

> **Status:** **Phase 4 Closed** — all 4 checkpoints (`p4-inventory-design`, `p4-inventory-api`, `p4-inventory-concurrency`, `p4-inventory-expiry`) implemented and verified against real PostgreSQL `16.16-alpine` Testcontainers.

### 9.1 Verified Acceptance Criteria & Test Coverage
- **Verification Command (Reused Passing Run):** `./mvnw -pl inventory-service -am verify` -> **`BUILD SUCCESS`, 20/20 tests passed (`0` failures, `0` errors, `0` skipped)**; zero `TODO`s in `inventory-service/src/`.
- **Stock Invariants & Transaction Boundaries:**
  - Flyway `V1__init_inventory_schema.sql` (`ddl-auto: validate`) enforces `on_hand >= 0`, `reserved >= 0`, `reserved <= on_hand`, `quantity > 0`, and `UNIQUE (order_id, sku)` directly in PostgreSQL.
  - Multi-item reservations execute in a single `@Transactional` boundary in deterministic `sku ASC` order; any `OUT_OF_STOCK` or `SKU_NOT_FOUND` rolls back the entire order atomically.
- **Idempotency & Expiry Races:**
  - `POST /inventory/reservations` enforces `Idempotency-Key` + SHA-256 request fingerprint via `reservation_order` (`INSERT ... ON CONFLICT DO NOTHING`): exact matches replay (`200 OK`), mismatched payloads fail (`409 IDEMPOTENCY_CONFLICT`), and 50 concurrent identical retries reserve stock exactly once.
  - `ReservationExpiryService` claims bounded batches at the `reservation_order` level (`FOR UPDATE OF ro SKIP LOCKED`), locks all `HELD` rows of claimed orders (`sku ASC, id ASC`), updates `stock_item` in `sku ASC` order, and increments `inventory_reservations_expired_total` strictly post-commit.
  - Verified zero partial order expiry, zero double-release across 8 concurrent workers and 20x release-vs-expiry races, zero confirms after expiry across 20x confirm-vs-expiry races, and zero metric drift on PostgreSQL transaction rollback.

### 9.2 Concurrency & Locking Benchmark Summary ([inventory-locking.md](file:///Users/arya/Desktop/FlashKart/docs/benchmarks/inventory-locking.md))
- **High-Contention Correctness (`InventoryConcurrencyIntegrationTest`, `HikariPool = 20`, Java 21 virtual threads):**
  - Last-item (`1 / 200`, repeated `20x`): exact `1` winner + `199` `OUT_OF_STOCK` on all 20 iterations.
  - Flash-sale burst (`50 / 500`): exact `50` successes + `450` `OUT_OF_STOCK`.
  - Single-order concurrent retries (`50` threads, `qty = 3`): exact `1` fresh + `49` replays (`reserved == 3`).
- **Locking Strategy Benchmark (`stock = 50`, `500` concurrent orders, Apple Silicon `aarch64`, PostgreSQL `16.16`):**
  - **Conditional `UPDATE` (Production):** `2,397.1 ops/s`, `avg = 136.06 ms`, `p99 = 187.04 ms`, `0` retries, `0` errors.
  - **Pessimistic `SELECT ... FOR UPDATE` (Test-only):** `2,111.0 ops/s`, `avg = 136.70 ms`, `p99 = 226.97 ms`, `0` retries, `0` errors.
  - **Optimistic `@Version` (Test-only, max 10 retries):** `2,020.3 ops/s`, `avg = 200.97 ms`, `p99 = 241.35 ms`, **`373` retries**, `0` errors.

### 9.3 Exposed Metrics ([metrics.md](file:///Users/arya/Desktop/FlashKart/docs/metrics.md))
- `inventory_reservations_total{action, outcome}`
- `inventory_reservation_duration_seconds{action}`
- `inventory_reservations_expired_total` (post-commit only)

### 9.4 Known Limitations (Deferred to Later Phases)
1. **No Event Publication on Expiry Yet:** The expiry sweeper updates PostgreSQL state and metrics only; emitting `InventoryReservationExpired` via an outbox for order cancellation choreography belongs to Phase 5 (`order-service`).
2. **Testcontainers Context-Cache Shutdown Delay:** Running all `@SpringBootTest` classes in one JVM can trigger a harmless 30s HikariCP shutdown wait when an earlier cached context's scheduler ticks after its per-class Postgres container stops; all 20 tests pass without errors.
3. **Full-Reactor Verification Deferred:** Per the progressive testing policy, full-reactor `./mvnw verify` is deferred to the next major cross-service integration milestone (`order-service` saga integration in Phase 5).
