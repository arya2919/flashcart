# Phase 4 — High-Contention Concurrency Tests & Locking Strategy Benchmark (`p4-inventory-concurrency`)

> **Status:** Completed — concurrency suite and benchmark verified against PostgreSQL 16.16 Testcontainers; results recorded in [inventory-locking.md](file:///Users/arya/Desktop/FlashKart/docs/benchmarks/inventory-locking.md).  
> **Depends On:** [p4-inventory-design.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p4-inventory-design.md) and [p4-inventory-api.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p4-inventory-api.md) (Completed).  
> **Scope:** Test-only concurrency verification & benchmarking suite in `inventory-service` (`src/test/java/...`) using real PostgreSQL `16.16-alpine` Testcontainers, plus `docs/benchmarks/inventory-locking.md`. Zero production code changes to `InventoryService`'s approved conditional `UPDATE` path.

---

## Why This Verification & Benchmark Matters

Unit tests and single-threaded CRUD tests cannot expose race conditions, lock contention bottlenecks, or connection-pool starvation. Testing against a **real PostgreSQL 16 engine** with **Java 21 virtual threads** behind a **start gate** and a **bounded HikariCP connection pool (`maximum-pool-size = 20`)** proves two things empirically:

1. **Correctness Under Extreme Contention:** Even when 200–500 virtual threads hit the exact same hot SKU simultaneously (and repeated 20 times for the last-item edge case), PostgreSQL + conditional `UPDATE` guarantees zero overselling, exact reservation counts, and `SUM(HELD quantity) == stock_item.reserved`.
2. **Quantitative Justification for Conditional `UPDATE`:** Measuring **Conditional `UPDATE`** vs. **Pessimistic `SELECT ... FOR UPDATE`** vs. **Optimistic `@Version` + retries** on the exact same PostgreSQL instance and workload demonstrates why optimistic locking suffers retry storms and spurious failures under hot-SKU contention, while keeping the alternative strategies strictly in `src/test/java/...`.

---

## 1. Concurrency Verification Suite (`InventoryConcurrencyIntegrationTest`)

Runs against `@ServiceConnection PostgreSQLContainer<>("postgres:16.16-alpine")` with bounded HikariCP (`spring.datasource.hikari.maximum-pool-size=20`, `connection-timeout=30000`) and Java 21 `Executors.newVirtualThreadPerTaskExecutor()`:

| # | Scenario | Setup | Exact Assertions |
| :--- | :--- | :--- | :--- |
| 1 | **Last-item contention (20x repeated)** | Loop 20 iterations (`LAST-ITEM-0..19`): `on_hand = 1`, `200` concurrent unique orders (`qty = 1`), `CountDownLatch` ready + start gates, bounded timeouts | Every single iteration: **exact `1` success**, **exact `199` `OUT_OF_STOCK`**, `0` unexpected errors, `reserved == 1`, `available == 0`, `COUNT(HELD) == 1`, `SUM(HELD quantity) == reserved` |
| 2 | **Flash-sale burst (50 / 500)** | `on_hand = 50`, `500` concurrent unique orders (`qty = 1`), `CountDownLatch` ready + start gates | **Exact `50` successes**, **exact `450` `OUT_OF_STOCK`**, `0` unexpected errors, `reserved == 50`, `available == 0`, `COUNT(HELD) == 50`, `SUM(HELD quantity) == reserved` |
| 3 | **Concurrent retries for one order** | `on_hand = 20`, `50` concurrent virtual threads submitting the **same `orderId` + `Idempotency-Key`** (`qty = 3`) | **Exact `1` fresh creation + `49` idempotent replays**, `reserved == 3`, `available == 17`, `COUNT(HELD) == 1`, `SUM(HELD quantity) == 3` |

---

## 2. Locking Strategy Benchmark (`InventoryLockingBenchmarkTest` — Test Scope Only)

All alternative strategies live strictly under `inventory-service/src/test/java/com/flashcart/inventory/benchmark/` (never deployed to production):

- **Equivalent Workload:** Hot single SKU (`on_hand = 50`, `500` concurrent unique orders of `qty = 1`, `Executors.newVirtualThreadPerTaskExecutor()`, bounded HikariCP pool `20`, warm-up run before timed measurement).
- **Three Strategies Compared:**
  1. **Conditional `UPDATE` (Production `InventoryService.reserve`):** `UPDATE stock_item SET reserved = reserved + :qty, version = version + 1 WHERE sku = :sku AND on_hand - reserved >= :qty`.
  2. **Pessimistic Locking (`TestPessimisticLockStrategy`):** `SELECT ... FROM stock_item WHERE sku = ? FOR UPDATE` -> availability check in Java -> `UPDATE stock_item` -> `INSERT reservation`.
  3. **Optimistic Locking with Retries (`TestOptimisticLockStrategy`):** `SELECT` -> availability check -> `UPDATE stock_item SET reserved = reserved + :qty, version = version + 1 WHERE sku = ? AND version = ?` -> on `0` rows affected, retry up to `10` times with small jittered backoff (`1..5ms`) until success, genuine `OUT_OF_STOCK`, or retry exhaustion.
- **Metrics Recorded & Written to `docs/benchmarks/inventory-locking.md`:**
  - Wall-clock duration & **throughput (ops/sec)**
  - Latency percentiles (**avg, p50, p95, p99, max** in ms)
  - Exact counts: **succeeded**, **OUT_OF_STOCK**, **optimistic retries**, **retry-exhausted / unexpected failures**
  - Post-run conservation invariant verification (`available >= 0`, `SUM(HELD quantity) == reserved`)

---

## 3. File List

### New Test Files (`inventory-service/src/test/java/com/flashcart/inventory/...`)
1. `InventoryConcurrencyIntegrationTest.java` — high-contention PostgreSQL Testcontainers verification (20x last-item `1/200`, flash-sale `50/500`, and 50-way concurrent single-order retries + full stock/reservation conservation assertions).
2. `benchmark/TestLockingStrategies.java` — test-only Pessimistic (`SELECT ... FOR UPDATE`) and Optimistic (`@Version` + bounded retries) reservation helpers using `TransactionTemplate` + `JdbcTemplate`.
3. `benchmark/InventoryLockingBenchmarkTest.java` — equivalent-workload PostgreSQL Testcontainers benchmark comparing all 3 strategies and asserting invariants on every strategy.

### New Documentation (1)
4. `docs/benchmarks/inventory-locking.md` — recorded benchmark methodology, hardware/container environment, actual measured tables (throughput, p50/p95/p99/max latency, retries, failures), and engineering conclusions.

---

## 4. Verification Plan (Progressive Testing Policy)

1. **During implementation:** Run focused concurrency and benchmark tests (`./mvnw -pl inventory-service -am test -Dtest=InventoryConcurrencyIntegrationTest,InventoryLockingBenchmarkTest -Dsurefire.failIfNoSpecifiedTests=false`).
2. **At checkpoint completion:** Run affected-module verification (`./mvnw -pl inventory-service -am verify`).
3. **Unrelated modules** will not be rerun (`common` and parent `pom.xml` remain unchanged).
