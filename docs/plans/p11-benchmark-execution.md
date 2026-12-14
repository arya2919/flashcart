# Phase 11.5 — Reproducible Benchmark Execution & Results Report Plan

**Status:** Completed (All 4 scenarios executed sequentially against isolated fixtures; results and raw artifacts recorded in `docs/benchmarks/results.md`)  
**Deliverable (upon approval):** `docs/benchmarks/results.md` + preserved raw k6 JSON/Markdown artifacts in `tools/load/results/`

---

## 1. Why a Disciplined Execution Protocol?

Uncontrolled benchmarks produce noisy, irreproducible numbers: cold JIT caches inflate early p99s, concurrent scenarios distort resource attribution, and checking database invariants before Sagas drain causes false failures. Separating **warm-up**, **sequential measured runs** (with repetition for variability), **Saga draining**, and **read-only cross-service auditing** produces trustworthy capacity numbers and lets us pinpoint the true first bottleneck from measured evidence alone.

---

## 2. Recorded Environment & Service Configuration

Every table in `docs/benchmarks/results.md` will be pinned to the exact measured environment:

- **Host Machine:** Apple M4 (10 cores), `16 GB` unified RAM, `macOS 27.2.1 (arm64)`
- **Runtime & Tools:** OpenJDK `21.0.12.1 (arm64)`, Spring Boot `3.5.16`, Spring Cloud `2025.0.3`, `k6 v2.4.0 (darwin/arm64)`
- **Code Revision:** Recorded via `git rev-parse --short HEAD` + dirty status (currently workspace has no `.git` directory — recorded honestly as `no-git / local workspace` with UTC date/time)
- **Docker Limits:** Docker Desktop `7.75 GiB` VM; `postgres: 512m`, `redis: 256m`, `kafka: 1024m`, `kafka-ui: 512m`, `elasticsearch: 1536m`, `prometheus: 512m`, `grafana: 512m`, `jaeger: 512m`
- **Service Configuration:**
  - All 7 JVMs run locally with `-Xmx384m` (`8080–8086`), `TRACING_SAMPLING_PROBABILITY=0.1` (10% sampling during load runs), `SIM_GATEWAY_DEFAULT_MODE=SUCCESS`, `SIM_GATEWAY_MIN_LATENCY_MS=20`, `SIM_GATEWAY_MAX_LATENCY_MS=100`, `OUTBOX_POLL_INTERVAL_MS=1000`.
  - **Scenarios 1–3 (Capacity Profile):** `GATEWAY_RL_READ_REPLENISH=500/1000`, `GATEWAY_RL_ORDER_CREATE_REPLENISH=200/400`, `GATEWAY_RL_CART_WRITE_REPLENISH=300/600`.
  - **Scenario 4 (Spike / Protection Profile):** Default gateway rate limits (`20/40` reads, `10/20` cart writes, `2/5` orders) to measure real edge throttling (`429`) vs. `5xx` protection.

---

## 3. Sequential Execution Protocol

1. **Pre-Flight & Health Verification:**
   - Start observability stack (`make up-obs` -> Prometheus `9090`, Jaeger `16686`, Grafana `3001`) and all 7 local services (`8080–8086`).
   - Verify `8/8` Prometheus targets `up` and all 7 `/actuator/health` endpoints `UP`.
   - Provision isolated `BENCH-*` fixtures via `tools/load/lib/setup-fixtures.sh` (non-destructive; never touches `SEED-*` data).
2. **Warm-Up Phase (Excluded from Reported Numbers):**
   - Run lightweight `SCALE=smoke` Browse + Checkout (`10s` each) to warm JVM JIT, connection pools (HikariCP, Lettuce, Kafka), and Redis catalog cache.
3. **Measured Runs (Sequential, With Variability Repetition):**
   - **Scenario 1 — Browse (`01-browse.js`, `200 VUs`):** Execute **2 runs** (`bench-browse-r1`, `bench-browse-r2`) sequentially to report run-to-run variability (RPS, `search` & `product_detail` p50/p95/p99, unexpected errors, dropped iterations).
   - **Scenario 2 — Checkout (`02-checkout.js`, `10 -> 100 VUs` over `5m`):** Execute full 5-minute ramp (`bench-chk-r1`), recording `orders_accepted_202`, `orders_confirmed`, `orders_cancelled`, `orders_timed_out`, confirmed orders/sec, HTTP & E2E checkout latency p50/p95/p99, and Redis cart cache hit ratio from Prometheus. Drain all pending Sagas afterward.
   - **Scenario 3 — Hot Item (`03-hot-item.js`, `500` unique logical orders competing for `100` units):** Execute **2 runs** with fresh `BENCH-HOT-<RUN_ID>` SKUs (`100` stock each) to capture variability and repeatability. After each run:
     1. Drain pending Sagas via `tools/load/lib/verify-hot-item.sh`.
     2. Run `tools/audit/run-consistency-audit.sh --user-prefix bench- --fixtures-file tools/load/.fixtures.json --drain-timeout 60` and record exact `PASS`/`FAIL` counts for all 8 rules.
   - **Scenario 4 — Spike (`04-spike.js`, `10 -> 300 VUs` in `10s`):** Restart `api-gateway` with default rate limits (`20/40` reads, `10/20` cart writes) and execute `04-spike.js`, recording `expected_rate_limited_429`, `unexpected_errors`, HTTP latency, and post-spike recovery.
4. **Observability & Resource Capture:**
   - Capture Prometheus query snapshots (`cart_catalog_cache_requests_total`, `outbox_pending_events`, `gateway_rate_limited_total`, `saga_completed_total`, JVM heap), `docker stats --no-stream`, and a representative Jaeger trace ID/critical path.
5. **Teardown:**
   - Stop all 7 temporary Java processes and run `make down-obs` cleanly (preserving all databases and raw k6 result files under `tools/load/results/`).

---

## 4. Structure of `docs/benchmarks/results.md`

1. **Environment & Configuration Manifest** (hardware, Docker limits, date, revision/worktree status, service flags, tool versions).
2. **Executive Summary Table** (all 4 scenarios, repeated-run variability, confirmed orders/sec, p50/p95/p99 HTTP & E2E latencies, `429`/error rates, dropped iterations).
3. **Per-Scenario Detailed Evidence** (Browse, Checkout, Hot Item + `8/8 PASS` consistency audit output, Spike + throttling & recovery).
4. **Observability & Resource Utilization** (Prometheus cache hit ratio, outbox queue depth, JVM heap, Docker container CPU/RAM, Jaeger critical-path trace reference, preserved raw artifact paths).
5. **Bottleneck Analysis & One Proposed Improvement** (strictly derived from the measured data — **proposed only, not implemented**).
6. **Phase 14 Failure-Recovery Benchmarks:** Explicitly marked **Pending (Phase 14)** (not yet measured).
