# Phase 11.3 — Reproducible k6 Load Testing Workloads (`tools/load/`)

**Status:** Completed (All 4 k6 workloads, isolated fixtures, reset guards, and JSON/Markdown exporters verified via lightweight smoke runs)  
**Scope:** `tools/load/` (`01-browse.js`, `02-checkout.js`, `03-hot-item.js`, `04-spike.js`, shared helpers, isolated fixture scripts, JSON/Markdown exporters, and `tools/load/README.md`)

---

## 1. Why Structured k6 Workloads & Asynchronous Measurement?

In an event-driven microservices architecture, naive HTTP load tests can be deeply misleading:
- `POST /api/orders` returns `202 Accepted` in milliseconds, *before* inventory reservation, payment capture, and order confirmation finish asynchronously over Kafka. Measuring only `202` latency hides Saga backlogs, outbox lag, and downstream failures.
- Under spikes, `429 Too Many Requests` (from `api-gateway`'s Redis token bucket) and `409 Conflict` (expected business conflicts) are **expected protective responses**, whereas `5xx` or dropped iterations indicate real capacity limits or bugs. Classifying them separately keeps thresholds honest without masking failures.
- **No destructive resets:** Benchmark fixtures must live under isolated `BENCH-*` SKUs and `bench-user-*` identities so existing development data (`SEED-*` products, user orders) is never deleted or corrupted.

---

## 2. Controlled Benchmark Environment & Safety Guards

Every test run records its active environment configuration in the exported JSON and Markdown reports:

| Control | Default Dev Setting | Recommended Capacity-Benchmark Setting | Purpose |
| :--- | :--- | :--- | :--- |
| **Gateway Rate Limits** | Reads `20/40`, Orders `2/5`, Cart `10/20` | `GATEWAY_RL_READ_REPLENISH=500`, `GATEWAY_RL_READ_BURST=1000`, `GATEWAY_RL_ORDER_CREATE_REPLENISH=200`, `GATEWAY_RL_ORDER_CREATE_BURST=400`, `GATEWAY_RL_CART_WRITE_REPLENISH=300`, `GATEWAY_RL_CART_WRITE_BURST=600` | Use default limits for Spike protection testing; raise limits when measuring backend throughput. |
| **Gateway Local Identity** | `SPRING_PROFILES_ACTIVE=local` (`GATEWAY_ALLOW_UNVERIFIED_USER_HEADER=true`) | Same (local benchmark only) | Allows unique `X-User-Id: bench-user-...` per VU/iteration. |
| **Payment Simulation** | `sim-gateway` (`50–800ms`) | `SIM_GATEWAY_DEFAULT_MODE=SUCCESS`, `SIM_GATEWAY_MIN_LATENCY_MS=20`, `SIM_GATEWAY_MAX_LATENCY_MS=100` | Deterministic low-variance payment timing for throughput runs. |
| **Trace Sampling** | `TRACING_SAMPLING_PROBABILITY=1.0` | `TRACING_SAMPLING_PROBABILITY=0.1` | Prevents Jaeger in-memory ring-buffer saturation at 200–300 VUs. |

### Isolated Fixture & Reset Guards (`tools/load/lib/`)
- **`setup-fixtures.sh`**: Non-destructively ensures deterministic `BENCH-BROWSE-1..5` and `BENCH-CHECKOUT-1` products exist via `catalog-service`, waits for `search-service` indexing, and provisions `onHand=100000` on `BENCH-CHECKOUT-1` and exact `onHand=100` on a run-scoped `BENCH-HOT-<runId>` SKU in `inventory-service`. Writes `tools/load/.fixtures.json` (gitignored).
- **`reset-bench.sh`**: Hard-guarded against accidental dev/prod deletion:
  1. Requires **both** `FLASHCART_ENV=benchmark` and `--confirm-benchmark-reset`.
  2. Rejects any non-localhost `GATEWAY_URL`.
  3. Only resets `BENCH-*` SKU stock levels via `PUT /inventory/BENCH-*` (never `DROP` or `TRUNCATE` tables).

---

## 3. Four k6 Scenarios (`tools/load/`)

All workloads use `k6` (`k6 v2.4.0` verified installed locally on `darwin/arm64`) and support overriding duration/VU scale via env vars (e.g., `SCALE=smoke` for quick CI/local verification vs. full profile defaults).

| Script | Workload Profile | Key Flow & Assertions | Endpoint Thresholds |
| :--- | :--- | :--- | :--- |
| **`01-browse.js`** | **Browse:** Ramp `0 -> 200 VUs` (30s), hold `200 VUs` (2m), ramp down (15s) | 70% `GET /api/search?q=...`, 30% `GET /api/catalog/products/{id}` | `http_req_duration{endpoint:search}` p95 `< 500ms`; `http_req_duration{endpoint:product_detail}` p95 `< 250ms`; `unexpected_errors < 0.01`; `dropped_iterations == 0` |
| **`02-checkout.js`** | **Checkout:** Ramp `10 -> 100 VUs` over `5m` (configurable) | Unique `X-User-Id` & `Idempotency-Key` -> `POST /api/cart/items` -> `POST /api/orders` (`202`) -> bounded `GET /api/orders/{id}/status` ETag poll (`1s` interval, `30s` max) until `Confirmed`/`Cancelled` | `http_req_duration{endpoint:order_create}` p95 `< 500ms`; `order_e2e_duration` p95 `< 10000ms`; `unexpected_errors < 0.01`; tracks `orders_accepted_202`, `orders_confirmed`, `orders_cancelled`, `orders_timed_out` separately |
| **`03-hot-item.js`** | **Hot Item:** `500` unique logical orders (`shared-iterations`, `50 VUs`) competing for **exact `100` units** (`BENCH-HOT-<runId>`) | Unique `X-User-Id` & `Idempotency-Key` -> `POST /api/orders` (`qty=1`) -> bounded terminal status poll | `unexpected_errors < 0.01`; post-run `verify-hot-item.sh` drains all pending Sagas (max `60s`) and asserts `onHand == 0`, `reserved == 0`, `available == 0`, **`confirmed == 100`**, **`cancelled == 400`** (zero overselling) |
| **`04-spike.js`** | **Spike:** `10 VUs` (15s) -> **`10 -> 300 VUs` in `10s`** -> hold `300 VUs` (30s) -> recover `10 VUs` (30s) | Mixed search, product detail, and cart reads/writes through `api-gateway` | Classifies `429` in `expected_rate_limited` (never hidden, never fails `unexpected_errors`); asserts `unexpected_errors < 0.02` and post-spike recovery |

---

## 4. Custom Metrics & JSON/Markdown Export (`tools/load/lib/summary.js`)

Every script shares `handleSummary(data)` from `tools/load/lib/summary.js`, writing:
- `tools/load/results/<scenario>-<timestamp>.json` — full k6 summary JSON + run metadata (`gatewayUrl`, `scenario`, `timestamp`, `runId`).
- `tools/load/results/<scenario>-<timestamp>.md` — human-readable Markdown report containing:
  - HTTP latency (`p50`, `p95`, `p99`) per endpoint tag
  - End-to-end checkout latency (`order_e2e_duration` `p50`/`p95`/`p99`)
  - Throughput (`http_reqs` / sec)
  - Separate counters for `orders_accepted_202`, `orders_confirmed`, `orders_cancelled`, `orders_timed_out`
  - Expected rejections (`expected_rejections_409_429`) vs. `unexpected_errors` (`5xx` / unexpected `4xx`)
  - `dropped_iterations` and threshold pass/fail status.

---

## 5. File List

### Added Files
1. `tools/load/README.md` — prerequisites, controlled environment variables, runnable commands for all 4 scenarios, smoke vs. full modes, and result interpretation guide.
2. `tools/load/lib/common.js` — shared fixture loader, unique ID/key generators, HTTP classification (`expected_409_429` vs. `unexpected_errors`), and bounded ETag status poller.
3. `tools/load/lib/summary.js` — shared `handleSummary` exporter generating both `.json` and `.md` reports under `tools/load/results/`.
4. `tools/load/lib/setup-fixtures.sh` — non-destructive `BENCH-*` product & inventory fixture provisioning script.
5. `tools/load/lib/verify-hot-item.sh` — post-run Saga drain & strict consistency verifier (`100` confirmed, `400` cancelled, `0` remaining stock, zero overselling).
6. `tools/load/lib/reset-bench.sh` — double-guarded benchmark-only fixture reset script.
7. `tools/load/01-browse.js`
8. `tools/load/02-checkout.js`
9. `tools/load/03-hot-item.js`
10. `tools/load/04-spike.js`

### Modified Files
1. `.gitignore` — ignore `tools/load/.fixtures.json` and `tools/load/results/` generated artifacts (keeping `tools/load/` scripts & README committed).

---

## 6. Verification Plan

1. **Static validation:** `bash -n tools/load/lib/*.sh` and `k6 inspect tools/load/0*.js` on all 4 k6 scripts.
2. **Guard verification:** Confirm `tools/load/lib/reset-bench.sh` refuses to run without `FLASHCART_ENV=benchmark` and `--confirm-benchmark-reset`.
3. **Live validation against local services:** Provision isolated `BENCH-*` fixtures via `setup-fixtures.sh`, run smoke/representative executions of the k6 workloads (including the `03-hot-item.js` contention test + `verify-hot-item.sh` drain check), verify JSON + Markdown report generation, and cleanly stop temporary services.
