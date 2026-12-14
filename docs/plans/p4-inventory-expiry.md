# Phase 4 — Scheduled Expiry of HELD Reservations (`p4-inventory-expiry`)

> **Status:** Completed — scheduled order-level expiry sweeper, controllable `Clock`, post-commit `inventory_reservations_expired_total` metric, and PostgreSQL Testcontainers tests verified (`./mvnw -pl inventory-service -am verify`).  
> **Depends On:** [p4-inventory-design.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p4-inventory-design.md), [p4-inventory-api.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p4-inventory-api.md) (Completed), and [p4-inventory-concurrency.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p4-inventory-concurrency.md) (Completed).  
> **Scope:** Scheduled, multi-instance-safe expiry sweeper for `HELD` reservations in `inventory-service`, controllable `Clock` injection, commit-guarded `inventory_reservations_expired_total` metric, and comprehensive PostgreSQL Testcontainers tests.

---

## 1. Why Order-Level Bounded Expiry & Commit-Guarded Metrics Matter

1. **Preventing Partial Order Expiry:** A naive row-level `LIMIT :batchSize FOR UPDATE SKIP LOCKED` query on `reservation` can split a multi-item order across batch boundaries—or skip one row locked by a concurrent `CONFIRM` while expiring the order's remaining rows. Claiming expired work at the **`reservation_order` (`order_id`) boundary** guarantees every multi-item order transitions **all-or-nothing** in a single ACID transaction.
2. **Deadlock-Free Multi-Instance Concurrency:** Every operation follows the strict lock-acquisition DAG:
   `reservation_order (order_id ASC, SKIP LOCKED)` -> `reservation (sku ASC, id ASC)` -> `stock_item (sku ASC)`.
   Multiple worker instances use `FOR UPDATE OF ro SKIP LOCKED` so they never claim the same `order_id` and never block each other, while concurrent `CONFIRM`/`RELEASE` calls on an expiring order serialize cleanly on `reservation` rows without deadlocks.
3. **Commit-Guarded Metrics:** Incrementing `inventory_reservations_expired_total` inside a transaction before commit would over-report expired holds if PostgreSQL rolls back at commit time. Running each batch inside `TransactionTemplate` and incrementing the Micrometer counter **only after `execute(...)` commits and returns normally** guarantees metric accuracy.
4. **Deterministic Time & Restart Recovery:** Injecting a controllable `java.time.Clock` into both `InventoryService` and `ReservationExpiryService` ensures exact 15-minute boundary verification (`now < expires_at` vs. `now >= expires_at`) without `Thread.sleep`. Because expiry state lives durably in PostgreSQL (`status = 'HELD' AND expires_at <= :now`), any worker restart automatically resumes sweeping overdue holds on the next tick.

---

## 2. Design Details

### 2.1 Configuration & Scheduling (`InventoryProperties` & `application.yml`)
Extend `InventoryProperties` (`flashcart.inventory.*`) with an `Expiry` nested record:
- `flashcart.inventory.expiry.enabled` (default `true`; disables scheduled ticks cleanly when `false`)
- `flashcart.inventory.expiry.poll-interval-ms` (default `15000`)
- `flashcart.inventory.expiry.batch-size` (default `100`, bounded orders per transaction)
- `flashcart.inventory.expiry.max-batches-per-run` (default `20`, caps work per scheduled tick while allowing backlog catch-up across bounded transactions)

Add two focused configuration classes:
- `InventoryClockConfig`: provides `@Bean @ConditionalOnMissingBean Clock clock() { return Clock.systemUTC(); }`.
- `InventorySchedulingConfig`: `@Configuration @EnableScheduling @ConditionalOnProperty(name = "flashcart.inventory.expiry.enabled", havingValue = "true", matchIfMissing = true)`.

### 2.2 Sweeper Algorithm (`ReservationExpiryService` + `ReservationExpiryScheduler`)
Each scheduled tick (`@Scheduled(fixedDelayString = "${flashcart.inventory.expiry.poll-interval-ms:15000}")`) invokes `ReservationExpiryService.expireDueReservations()`, which loops up to `maxBatchesPerRun` calling `expireNextBatch(batchSize)` until a batch claims fewer than `batchSize` orders (or `0`):

Inside `expireNextBatch(int batchSize)` (one `TransactionTemplate` transaction):
1. **Claim bounded batch of expired orders (`FOR UPDATE SKIP LOCKED`):**
   ```sql
   SELECT ro.order_id
   FROM reservation_order ro
   WHERE EXISTS (
       SELECT 1
       FROM reservation r
       WHERE r.order_id = ro.order_id
         AND r.status = 'HELD'
         AND r.expires_at <= ?
   )
   ORDER BY ro.order_id ASC
   LIMIT ?
   FOR UPDATE OF ro SKIP LOCKED
   ```
   If empty, return `0`.
2. **Lock all `HELD` reservation rows for the claimed orders in deterministic order:**
   ```sql
   SELECT id, order_id, sku, quantity, status, expires_at, created_at, updated_at
   FROM reservation
   WHERE order_id = ANY(?) AND status = 'HELD'
   ORDER BY sku ASC, id ASC
   FOR UPDATE
   ```
   - Group rows by `order_id`. For safety against any skewed `expires_at`, only expire an order if **all** its `HELD` rows satisfy `!now.isBefore(row.expiresAt())` (preventing partial order expiry).
   - If a concurrent `CONFIRM` or `RELEASE` already transitioned the order before `FOR UPDATE` acquired the lock, `status = 'HELD'` excludes those rows automatically (zero double-release).
3. **Transition `HELD -> EXPIRED` & Aggregate Stock Release in `sku ASC` Order:**
   - For each eligible row, run `transitionReservationStatus(id, HELD, EXPIRED, now)` (`WHERE id = ? AND status = 'HELD'`), asserting `updated == 1`.
   - Accumulate released quantities into a `TreeMap<String, Integer>` (`sku ASC`).
   - For each `(sku, totalQty)` in `sku ASC` order, run `releaseReservedStock(sku, totalQty, now)` (`WHERE sku = ? AND reserved >= ?`), asserting `updated == 1` (any failure throws `IllegalStateException` and rolls back the entire batch transaction).
4. **Commit-Guarded Metric Increment (Post-Commit Only):**
   - After `transactionTemplate.execute(...)` commits and returns `expiredReservationCount > 0`, increment Micrometer counter `inventory.reservations.expired` (exported to Prometheus as `inventory_reservations_expired_total`) by `expiredReservationCount`.
   - If the transaction throws or rolls back, the counter is **not** incremented.

### 2.3 Strict Confirm-After-Expiry Guard (`InventoryService`)
- Update `InventoryService` to inject `Clock` via constructor (replacing `Instant.now()` calls with `Instant.now(clock)`).
- Existing `confirm(orderId)` already enforces `if (res.status() == HELD && !now.isBefore(res.expiresAt()))` -> `409 RESERVATION_EXPIRED`, and `status == EXPIRED` -> `409 RESERVATION_EXPIRED`. Sharing the injected `Clock` ensures `confirm` and `expire` agree on the exact expiry boundary (`expires_at <= now`).

---

## 3. File List

### Modified Production Files (5)
1. `inventory-service/src/main/resources/application.yml` — add `flashcart.inventory.expiry.*` defaults.
2. `inventory-service/src/main/java/com/flashcart/inventory/config/InventoryProperties.java` — add `Expiry` configuration record with safe defaults.
3. `inventory-service/src/main/java/com/flashcart/inventory/metrics/InventoryMetrics.java` — add `METRIC_RESERVATIONS_EXPIRED = "inventory.reservations.expired"` (`inventory_reservations_expired_total`) and `recordExpiredReservations(int count)`.
4. `inventory-service/src/main/java/com/flashcart/inventory/repository/InventoryJdbcRepository.java` — add `claimExpiredOrderIdsForUpdateSkipLocked(Instant now, int limit)` and `lockHeldReservationsForOrders(List<UUID> orderIds)`.
5. `inventory-service/src/main/java/com/flashcart/inventory/service/InventoryService.java` — inject `Clock` via constructor and use `Instant.now(clock)`.

### New Production Files (4)
6. `inventory-service/src/main/java/com/flashcart/inventory/config/InventoryClockConfig.java` — default `Clock.systemUTC()` bean (`@ConditionalOnMissingBean`).
7. `inventory-service/src/main/java/com/flashcart/inventory/config/InventorySchedulingConfig.java` — conditional `@EnableScheduling`.
8. `inventory-service/src/main/java/com/flashcart/inventory/service/ReservationExpiryService.java` — bounded batch expiry processor with `TransactionTemplate` and post-commit metric increment.
9. `inventory-service/src/main/java/com/flashcart/inventory/service/ReservationExpiryScheduler.java` — `@Scheduled` entry point delegating to `ReservationExpiryService`.

### Updated / New Test Files (2)
10. `inventory-service/src/test/java/com/flashcart/inventory/service/InventoryServiceTest.java` — update constructor call to pass fixed `Clock`.
11. `inventory-service/src/test/java/com/flashcart/inventory/ReservationExpiryIntegrationTest.java` — PostgreSQL `16.16-alpine` Testcontainers suite with a mutable test `Clock` covering:
    - **Expiry boundary:** `t = 14m59s` (still `HELD`, confirmable) vs. `t = 15m00s` (expired, stock returned, confirm returns `409 RESERVATION_EXPIRED`, `inventory_reservations_expired_total` incremented).
    - **Multi-item order & bounded batching:** multi-SKU orders never partially expire even when `batchSize = 1`; multiple batches drain backlog cleanly; repeated execution is idempotent (`0` extra releases, metric unchanged).
    - **Concurrent workers (multi-instance simulation):** multiple virtual-thread workers invoking `expireNextBatch` simultaneously against expired orders -> zero duplicate releases, exact stock conservation, exact metric total.
    - **Confirm-vs-Expiry race:** concurrent `confirm(orderId)` and `expireDueReservations()` at the boundary -> either confirm succeeds and expiry skips, or expiry succeeds and confirm returns `409 RESERVATION_EXPIRED`; stock accounting always exact.
    - **Release-vs-Expiry race:** concurrent `release(orderId)` and `expireDueReservations()` -> stock decremented **exactly once** (zero double-release).
    - **Transaction rollback:** simulated DB failure during stock release rolls back reservation state transitions to `HELD` and leaves `inventory_reservations_expired_total` **unincremented** (and subsequent retry succeeds, simulating restart recovery).

---

## 4. Verification Plan (Progressive Testing Policy)
1. **During implementation:** Compile `inventory-service` and run focused tests (`InventoryServiceTest`, `ReservationExpiryIntegrationTest`).
2. **At checkpoint completion:** Run affected-module verification (`./mvnw -pl inventory-service -am verify`) so all unit, API, concurrency, benchmark, and expiry tests pass together.
3. **Unrelated modules** will not be rerun (`common` and parent `pom.xml` remain unchanged).
