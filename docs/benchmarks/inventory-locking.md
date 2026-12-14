# Inventory Locking Strategy Benchmark

> **Date:** 2026-12-11  
> **Service:** `inventory-service` (Phase 4 — Prompt 4.3)  
> **Source:** [InventoryLockingBenchmarkTest.java](file:///Users/arya/Desktop/FlashKart/inventory-service/src/test/java/com/flashcart/inventory/benchmark/InventoryLockingBenchmarkTest.java), [TestLockingStrategies.java](file:///Users/arya/Desktop/FlashKart/inventory-service/src/test/java/com/flashcart/inventory/benchmark/TestLockingStrategies.java)  
> **Production Strategy:** **Conditional `UPDATE`** (Pessimistic and Optimistic implementations live strictly under `src/test/java/...` for benchmarking only).

---

## 1. Environment & Methodology

| Parameter | Value |
| :--- | :--- |
| **JVM** | Eclipse Temurin / OpenJDK `21.0.12.1` |
| **OS / Architecture** | macOS (`aarch64`, Apple Silicon, `10` logical CPUs) |
| **Database** | PostgreSQL `16.16` (`postgres:16.16-alpine` Testcontainer, `READ COMMITTED`) |
| **Connection Pool** | HikariCP, `maximum-pool-size = 20`, `connection-timeout = 30000 ms` |
| **Concurrency Model** | Java 21 virtual threads (`Executors.newVirtualThreadPerTaskExecutor()`) |
| **Synchronization** | Two-latch barrier (`CountDownLatch ready` + `CountDownLatch start`) to force simultaneous arrival |
| **Warm-up Pass** | `stock = 20`, `100` concurrent unique orders (`qty = 1`) per strategy (discarded from timing, validated for invariants, tables cleaned before timed run) |
| **Measured Workload** | Single hot SKU, `on_hand = 50`, `500` concurrent unique orders (`qty = 1`), full real PostgreSQL transactions (`reservation_order` + `stock_item` + `reservation`) |
| **Optimistic Retry Policy** | Max `10` retries (`11` total attempts) with `1..5 ms` jittered backoff on `version` CAS miss |

Every strategy was validated after both warm-up and timed runs for strict conservation invariants:
- `0 <= reserved <= on_hand` (`available >= 0`)
- `COUNT(reservation WHERE status = 'HELD') == stock_item.reserved == succeeded`
- `SUM(quantity WHERE status = 'HELD') == stock_item.reserved`
- `0` unexpected errors

---

## 2. Measured Results (`stock = 50`, `500` Concurrent Unique Orders)

| Strategy | Wall Time (ms) | Throughput (ops/s) | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | Succeeded | `OUT_OF_STOCK` | Total Retries | Retry Exhausted | Errors |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Conditional `UPDATE` (Production)** | **208.6** | **2,397.1** | **136.06** | 149.42 | **184.45** | **187.04** | **205.85** | 50 | 450 | 0 | 0 | 0 |
| **Pessimistic `SELECT ... FOR UPDATE`** | 236.9 | 2,111.0 | 136.70 | **138.20** | 221.02 | 226.97 | 228.10 | 50 | 450 | 0 | 0 | 0 |
| **Optimistic `@Version` (max 10 retries)** | 247.5 | 2,020.3 | 200.97 | 213.40 | 239.72 | 241.35 | 243.35 | 50 | 450 | **373** | 0 | 0 |

---

## 3. High-Contention Correctness Suite (`InventoryConcurrencyIntegrationTest`)

Executed against PostgreSQL `16.16-alpine` with `HikariPool = 20`, Java 21 virtual threads, start gates, and deterministic table cleanup:

| Scenario | Parameters | Actual Result | Conservation Invariants |
| :--- | :--- | :--- | :--- |
| **Last-item contention (20x loop)** | `20` iterations × (`on_hand = 1`, `200` concurrent unique orders) | **Every iteration:** `1` success, `199` `OUT_OF_STOCK`, `0` errors | `available == 0`, `COUNT(HELD) == 1`, `SUM(HELD) == reserved == 1` |
| **Flash-sale burst** | `on_hand = 50`, `500` concurrent unique orders | `50` successes, `450` `OUT_OF_STOCK`, `0` errors | `available == 0`, `COUNT(HELD) == 50`, `SUM(HELD) == reserved == 50` |
| **Concurrent retries for one order** | `on_hand = 20`, `50` concurrent identical `(orderId, Idempotency-Key)` requests (`qty = 3`) | `1` fresh creation, `49` idempotent replays, `0` errors | `available == 17`, `COUNT(HELD) == 1`, `SUM(HELD) == reserved == 3` |

---

## 4. Engineering Conclusions

1. **Conditional `UPDATE` Wins on Throughput and Tail Latency:**
   - Achieved the highest throughput (**2,397.1 ops/s**, `+13.6%` over Pessimistic and `+18.7%` over Optimistic) and the lowest tail latency (**p95 = 184.45 ms**, **p99 = 187.04 ms**, **max = 205.85 ms**) with **zero retries**.
   - Combining the availability guard and stock increment into a single atomic SQL statement (`WHERE sku = ? AND on_hand - reserved >= ?`) eliminates the extra client-to-PostgreSQL round-trip that `SELECT ... FOR UPDATE` pays while holding the row lock.
2. **Pessimistic `SELECT ... FOR UPDATE` Is Correct and Predictable, but Pays an Extra Round-Trip:**
   - Produced zero retries and zero failures, with slightly tighter median latency (`p50 = 138.20 ms`), but `p95/p99` tail latency increased by **+36 to +40 ms** because each transaction holds the exclusive row lock across two sequential statements (`SELECT ... FOR UPDATE` then `UPDATE`).
3. **Optimistic `@Version` Suffers Retry Storms and Transaction Rollback Waste Under Hot-SKU Contention:**
   - Required **373 retries** (and 373 rolled-back PostgreSQL transactions) for just 500 requests—inflating average latency by **+47.7%** (`200.97 ms` vs. `136.06 ms`) and p50 latency by **+42.8%** (`213.40 ms` vs. `149.42 ms`).
   - Retry exhaustion stayed at `0` in this `50/500` run primarily because once all 50 units were taken, retrying threads observed `on_hand - reserved < 1` on their next `SELECT` and exited cleanly with `OUT_OF_STOCK`. Under workloads where stock remains available across hundreds of concurrent buyers (e.g., `stock = 500`, `500` concurrent orders), optimistic CAS collisions compound further and risk spurious retry exhaustion.
4. **Bounded Connection Pool (`20`) Absorbed 500 Virtual Threads Cleanly:**
   - With `HikariPool = 20`, all 500 virtual threads queued cleanly in Java without deadlocking PostgreSQL or exhausting DB backend processes (`max_connections`), confirming that virtual threads + bounded JDBC pools are the right backpressure model for `inventory-service`.

---

## 5. Reproduction Command

```bash
./mvnw -pl inventory-service -am test \
  -Dtest=InventoryConcurrencyIntegrationTest,InventoryLockingBenchmarkTest \
  -Dsurefire.failIfNoSpecifiedTests=false
```
