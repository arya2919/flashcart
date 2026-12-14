# FlashCart — Phase 11 Benchmark Results (`docs/benchmarks/results.md`)

---

## 1. Environment & Configuration Manifest

| Property | Measured Value |
| :--- | :--- |
| **Execution Date (UTC)** | `2026-12-13` (`16:00Z – 16:20Z`) |
| **Host Hardware** | Apple M4 (`10` cores), `16 GB` unified RAM, `macOS 27.2.1 (arm64)` |
| **Code Revision / Worktree** | Local workspace (`no-git` — git repository not initialized; all builds reused from verified Prompt 11.2 JARs) |
| **Java / Spring Stack** | OpenJDK `21.0.12.1 (arm64)`, Spring Boot `3.5.16`, Spring Cloud `2025.0.3` |
| **Load Generator** | `k6 v2.4.0 (darwin/arm64)` running on same host |
| **Docker Desktop VM** | `7.75 GiB` memory limit (`arm64` native images only) |
| **Container Memory Limits** | `postgres: 512m`, `redis: 256m`, `kafka: 1024m`, `kafka-ui: 512m`, `elasticsearch: 1536m` (`ES_JAVA_OPTS=-Xms512m -Xmx512m`), `prometheus: 512m`, `grafana: 512m`, `jaeger: 512m` |
| **JVM Service Config (7 services)** | `-Xmx384m` each (`8080–8086`), `TRACING_SAMPLING_PROBABILITY=0.1` (`10%`), `OUTBOX_POLL_INTERVAL_MS=1000`, `OUTBOX_BATCH_SIZE=50` |
| **Payment Simulation** | `SPRING_PROFILES_ACTIVE=sim-gateway`, `SIM_GATEWAY_DEFAULT_MODE=SUCCESS`, `SIM_GATEWAY_MIN_LATENCY_MS=20`, `SIM_GATEWAY_MAX_LATENCY_MS=100` |
| **Gateway Rate Limits (Scenarios 1–3)** | Capacity profile: reads `500/1000`, orders `200/400`, cart `300/600` (`SPRING_PROFILES_ACTIVE=local`) |
| **Gateway Rate Limits (Scenario 4 Spike)** | Default profile: reads `20/40`, cart `10/20`, orders `2/5` |
| **Warm-Up (Excluded)** | `SCALE=smoke` Browse (`10s`, 5 VUs) + Checkout (`11s`, 2 VUs) against isolated `BENCH-*` fixtures prior to measured runs |

---

## 2. Executive Summary (All Runs Retained, Including Missed Thresholds)

| Scenario & Run ID | Profile | Requests (RPS) | Endpoint `p50 / p95 / p99` | E2E Checkout `p50 / p95 / p99` | `202` -> `Confirmed` / `Cancelled` | Expected `429/409` | Unexpected Errors | Dropped Iter | k6 Status |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **1. Browse (`brw01`)** | 200 VUs, 2m45s | `14,539` (`88.02/s`) | `search`: `2623 / 3451 / 3698 ms`<br>`product_detail`: `33 / 86 / 114 ms` | n/a | n/a | `0` | `0.00%` | `0` | **FAIL** (`search p95 > 500ms`) |
| **1. Browse (`brw02`)** | 200 VUs, 2m45s | `15,653` (`94.82/s`) | `search`: `2487 / 3486 / 5001 ms`<br>`product_detail`: `27 / 73 / 122 ms` | n/a | n/a | `0` | `1.19%` (5s timeouts) | `0` | **FAIL** (`search p95 > 500ms`, `err > 1%`) |
| **2. Checkout (`chk01`)** | 10->100 VUs, 5m30s | `24,713` (`74.05/s`) | `cart_add`: `6 / 12 / 19 ms`<br>`order_create`: `10 / 18 / 37 ms` | **`6042 / 10055 / 10074 ms`** | **`2,640` -> `2,640` / `0`** (`7.91 confirmed/s`) | `0` | `0.00%` | `0` | **PASS (4/4)** |
| **3. Hot Item (`hot01`)** | 500 orders vs. 100 units (50 VUs) | `2,808` (`72.79/s`) | `order_create`: `12 / 177 / 202 ms` | `3030 / 7229 / 8289 ms` | **`500` -> `100` / `400`** | `0` | `0.00%` | `0` | **PASS (2/2)** |
| **3. Hot Item (`hot02`)** | 500 orders vs. 100 units (50 VUs) | `2,716` (`74.46/s`) | `order_create`: `14 / 74 / 107 ms` | `3039 / 6578 / 8137 ms` | **`492` -> `100` / `392`** | `0` | `0.29%` (8 bulkhead `503`s) | `0` | **PASS (2/2)** |
| **4. Spike (`spk01`)** | 10->300 VUs in 10s (default limits) | `131,246` (`1542.45/s`) | Overall HTTP: `3.19 / 84.11 / 166.58 ms` | n/a | n/a | **`101,715`** (`429`) | `0.00%` | `0` | **PASS (1/1)** |

---

## 3. Detailed Scenario & Consistency Audit Evidence

### Scenario 1 — Browse (`01-browse.js`, 200 VUs x2)
- `product_detail` (`catalog-service` -> PostgreSQL) stayed fast and consistent across both runs (`p95 = 86ms` in `brw01`, `73ms` in `brw02`, well under the `250ms` threshold).
- `search` (`search-service` -> single-node Elasticsearch `512m` JVM heap) saturated under ~140 concurrent `multi_match` + `fuzziness: AUTO` + `highlight` queries (`p95 = 3,451ms` in `brw01`; `p95 = 3,486ms` with `1.19%` client-side `5s` timeouts in `brw02`). Both failed runs are retained above.

### Scenario 2 — Checkout (`02-checkout.js`, 10 -> 100 VUs over 5 minutes)
- Accepted **`2,640`** orders (`202 Accepted`) and confirmed **`2,640`** orders (`100.0%` completion, `0` cancelled, `0` polling timeouts, **`7.91 confirmed orders/sec`** average over `333.7s`).
- Synchronous HTTP API remained sub-20ms (`cart_add p95 = 12ms`, `order_create p95 = 18ms`), while asynchronous E2E checkout latency rose from `~3.1s` (low load) to `p50 = 6.04s / p95 = 10.06s` at 100 VUs as outbox relays processed 50-row batches every `1s`.
- **Cart Catalog Cache Hit Ratio (Prometheus post-Checkout):** `5,272` hits vs. `7` misses = **`99.87%`** (and **`99.98%`** cumulative after Spike: `57,738` hits / `9` misses).

### Scenario 3 — Hot Item (`03-hot-item.js`, 500 Unique Logical Orders for 100 Units x2)
- **Run 1 (`hot01`, `BENCH-HOT-HOT01`):** `500` accepted -> **exact `100` `Confirmed`**, **exact `400` `Cancelled`**, `0.00%` unexpected errors.
  - `verify-hot-item.sh`: `Drain complete: sku=BENCH-HOT-HOT01 onHand=0 reserved=0 available=0`.
  - `run-consistency-audit.sh --user-prefix bench-hot-hot01`: **`8/8 rules PASSED, 0 FAILED`** (exit `0`, `500` orders audited).
- **Run 2 (`hot02`, `BENCH-HOT-HOT02`):** `492` accepted -> **exact `100` `Confirmed`**, **`392` `Cancelled`**, `8` requests (`0.29%`) rejected by `order-service`'s `25`-call `catalogClient` Resilience4j bulkhead during the initial 50-VU simultaneous burst.
  - `verify-hot-item.sh`: `Drain complete: sku=BENCH-HOT-HOT02 onHand=0 reserved=0 available=0`.
  - `run-consistency-audit.sh --user-prefix bench-hot-hot02`: **`8/8 rules PASSED, 0 FAILED`** (exit `0`, `492` orders audited).
- **Zero overselling across 1,000 competing logical orders in both runs.**

### Scenario 4 — Spike (`04-spike.js`, 10 -> 300 VUs in 10s, Default Gateway Rate Limits)
- Sustained **`1,542.45 req/s`** (`131,246` requests) with **`0.00%` unexpected errors** (`0` `5xx`, `0` dropped iterations).
- `api-gateway` Redis token-bucket cleanly shed **`101,715`** excess requests with `429 Too Many Requests` (`search-read: 64,092`, `catalog-products-read: 37,623` — exact 1:1 match with Prometheus `gateway_rate_limited_total`) and recovered immediately as VUs ramped back to `10`.

---

## 4. Observability, Resource Utilization & Preserved Artifacts

### Prometheus 15-Minute Service `p95` Latency & JVM Heap (Post-Suite Snapshot)

| Service | 15m HTTP `p95` Latency (Prometheus) | JVM Heap Used (`-Xmx384m`) |
| :--- | :--- | :--- |
| **`search-service`** | **`4,841 ms`** | `84.4 MiB` |
| `payment-service` | `132 ms` | `55.6 MiB` |
| `api-gateway` | `85 ms` | `116.8 MiB` |
| `cart-service` | `69 ms` | `54.5 MiB` |
| `catalog-service` | `43 ms` | `84.0 MiB` |
| `inventory-service` | `33 ms` | `63.6 MiB` |
| `order-service` | `12 ms` | `53.7 MiB` |

### Docker Container Peak Resource Usage (`docker stats --no-stream`)
- `flashcart-elasticsearch-1`: `1.031 GiB / 1.5 GiB` (`68.71%`)
- `flashcart-kafka-1`: `731.7 MiB / 1 GiB` (`71.46%`)
- `flashcart-postgres-1`: `183.8 MiB / 512 MiB` (`35.90%`)
- `flashcart-redis-1`: `26.96 MiB / 256 MiB` (`10.53%`)
- `flashcart-jaeger-1`: `197.2 MiB / 512 MiB` (`38.52%`)
- `flashcart-prometheus-1`: `60.96 MiB / 512 MiB` (`11.91%`)
- `flashcart-grafana-1`: `80.82 MiB / 512 MiB` (`15.79%`)

### Preserved Raw Result Artifacts (`tools/load/results/`)
- `01-browse-full-brw01-2026-12-13T16-03-04-267Z.{json,md}`
- `01-browse-full-brw02-2026-12-13T16-05-54-803Z.{json,md}`
- `02-checkout-full-chk01-2026-12-13T16-11-50-453Z.{json,md}`
- `03-hot-item-full-hot01-2026-12-13T16-14-37-178Z.{json,md}`
- `03-hot-item-full-hot02-2026-12-13T16-15-18-248Z.{json,md}`
- `04-spike-full-spk01-2026-12-13T16-19-44-650Z.{json,md}`
- Distributed trace critical-path reference from Prompt 11.2 (`traceID = fdbd11c02be32df8b774488a9b34d9c3`, 21 spans across 5 services) plus `10%` sampled traces stored in Jaeger during this suite.

---

## 5. Bottleneck Identification & One Proposed Improvement (Not Implemented)

### #1 Measured Bottleneck: `search-service` -> Single-Node Elasticsearch Fuzzy + Highlight Queries Under 200 VUs
- **Evidence:** Both `01-browse` runs missed the `search` `p95 < 500ms` SLO by **~7x** (`p95 = 3,451ms` in `brw01`, `3,486ms` with `1.19%` 5s timeouts in `brw02`), and Prometheus confirmed `search-service` had a `4,841ms` 15m `p95` while every other service stayed between `12ms` and `132ms`.
- **Root Cause:** Every `GET /api/search` executes an uncached Elasticsearch `multi_match` query with `fuzziness: AUTO` and snippet `highlight` over 10,000+ documents against a single-node `512m`-heap Elasticsearch container.
- **One Proposed Improvement (Not Implemented Yet):** Add a **short-TTL Redis search-result cache (e.g., `15–30s` TTL keyed by canonicalized `q + filters + sort + page + size`)** with single-flight coalescing in `search-service` (mirroring `cart-service`'s `99.98%` hit-ratio cache-aside design), and restrict `fuzziness: AUTO` to a fallback query only when an exact/prefix `multi_match` returns zero hits.

*(Secondary observation for future tuning: during `02-checkout` at 100 VUs, E2E Saga latency reached `p95 = 10.06s` even though HTTP latency was `18ms`, driven by `OUTBOX_POLL_INTERVAL_MS=1000` + `OUTBOX_BATCH_SIZE=50` across 4 async outbox hops.)*

---

## 6. Phase 14 Failure-Recovery Benchmarks

- **Status:** **Pending (Phase 14)** — Chaos/kill-during-load recovery benchmarks (killing `order-service`, `inventory-service`, `payment-service`, or Kafka mid-workload and measuring recovery time + post-recovery consistency) are not yet executed and will be measured separately in Phase 14.
