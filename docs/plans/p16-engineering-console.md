# Phase 16.1 — Local Engineering Demo Console Design (`docs/plans/p16-engineering-console.md`)

**Status:** Completed (2026-12-14)  
**Scope:** Design only — a standalone, local-only **Engineering Demo Console** (`tools/demo-console/`) for live technical interviews. Reuses existing FlashCart APIs, Prometheus metrics, admin endpoints, and `tools/audit/run-consistency-audit.sh`. Zero changes to `frontend/` or backend microservices, zero duplicated business logic, zero fabricated measurements, and zero code/builds in this step.

---

## 1. Architecture & Security Isolation

```mermaid
flowchart LR
    Browser["Interviewer Browser\nhttp://127.0.0.1:3099"] --> BFF["Local Demo Console BFF\n(Node/TS, 127.0.0.1:3099 only)\nHolds admin tokens server-side"]
    BFF -->|"Public checkout/search/cart"| GW["api-gateway :8080\n(kind Ingress or local)"]
    BFF -->|"Protected admin timeline\n(X-Admin-Token)"| ORD["order-service :8085\nGET /orders/{id}/timeline"]
    BFF -->|"Protected sim mode\n(X-Admin-Token, mutex + finally)"| PAY["payment-service :8086\nPOST /sim-gateway/admin/mode"]
    BFF -->|"Stock provision & verify"| INV["inventory-service :8084\nPUT/GET /inventory/{sku}"]
    BFF -->|"Live PromQL / scrape"| PROM["Prometheus :9090\n(or /actuator/prometheus)"]
    BFF -->|"Read-only child process"| AUDIT["tools/audit/run-consistency-audit.sh"]
```

### Why a Standalone Local BFF (`tools/demo-console/`) Instead of Extending `frontend/`?
1. **Storefront Stays Pure:** `frontend/` remains a clean customer storefront with zero admin/chaos controls.
2. **Secrets Never Reach Browser JS:** `ORDER_ADMIN_TOKEN`, `PAYMENT_SIM_ADMIN_TOKEN`, and read-only Postgres credentials stay strictly in the local Node process (loaded from `.env` or `flashcart-secrets`), never bundled into browser code or exposed through `api-gateway`.
3. **Strict Local-Only Guardrails:**
   - Binds strictly to `127.0.0.1:3099` (never `0.0.0.0`, never deployed to Kubernetes Ingress).
   - Requires explicit `DEMO_CONSOLE_ENABLED=true` opt-in.
   - **Global Demo Mutex:** Only one mutating demo executes at a time so `sim-gateway` mode toggles (`DECLINE` / `CHARGE_BEFORE_TIMEOUT`) never race against another demo; `try/finally` always restores `SUCCESS`.
   - **Data Preservation:** Every demo creates isolated `DEMO-<scenario>-<timestamp>` SKUs and `demo-console-<timestamp>` user IDs—never resetting or deleting existing data.

---

## 2. Feature Design (Reusing Real APIs, Metrics & Scripts)

### 2.1 Live Service Health & Architecture Overview
- **Source:** Parallel bounded (`2s` timeout) `GET /actuator/health` calls to all 7 services (`api-gateway:9091`, `catalog:8081`, `search:8082`, `cart:8083`, `inventory:8084`, `order:8085`, `payment:8086`), plus optional read-only `kubectl get pods,hpa -n flashcart -o json` when `kind-flashcart-local` is active.
- **UI:** Interactive topology cards showing `UP`/`DOWN`, HTTP latency, component health (`db`, `redis`, `kafka`, `elasticsearch`), and active replica counts.

### 2.2 Live Metrics & Telemetry Panel (Zero Fabricated Numbers)
Queries Prometheus HTTP API (`GET http://127.0.0.1:9090/api/v1/query`) using the exact verified PromQL expressions from [docs/metrics.md](file:///Users/arya/Desktop/FlashKart/docs/metrics.md), with direct `/actuator/prometheus` scrape fallback when Prometheus is stopped (and explicit `"Unavailable"` status if neither is reachable):

| Panel Metric | Actual Prometheus Metric / PromQL |
| :--- | :--- |
| **Gateway Throughput** | `sum(rate(http_server_requests_seconds_count{application="api-gateway"}[5m]))` |
| **Gateway p95 / p99 Latency** | `histogram_quantile(0.95\|0.99, sum by (le) (rate(http_server_requests_seconds_bucket{application="api-gateway"}[5m])))` |
| **Cart Cache Hit Ratio (5m)** | `sum(rate(cart_catalog_cache_requests_total{outcome=~"hit\|negative_hit"}[5m])) / sum(rate(cart_catalog_cache_requests_total{outcome=~"hit\|negative_hit\|miss\|not_found"}[5m]))` |
| **Outbox Pending Events** | `sum by (application) (outbox_pending_events)` |
| **Kafka Consumer Lag** | `max by (application, topic) (kafka_consumer_fetch_manager_records_lag_max)` |
| **Payment Outcomes & Deduplication** | `sum by (result) (payment_charges_total)` & `payment_duplicate_prevented_total` |

### 2.3 Demo 1 — Last-Item Concurrency (`onHand = 1` vs. `N` Concurrent Orders)
- **Workflow:**
  1. Create isolated product `DEMO-LAST-<ts>` (`priceCents: 2499`, `USD`) via `POST /api/catalog/products` and provision `onHand: 1` via `PUT /inventory/{sku}`.
  2. Fire `N` (default `20`, bounded `5–50`) concurrent unique `POST /api/orders` requests (unique `X-User-Id` & `Idempotency-Key` per request) through `api-gateway`.
  3. Poll/drain all accepted orders until terminal (`Confirmed` or `Cancelled`), then read `GET /inventory/{sku}`.
- **Measured Evidence Displayed:** Accepted count, **`Confirmed = 1`**, **`Cancelled (OUT_OF_STOCK) = N - 1`**, final `onHand = 0, reserved = 0`, `oversold = 0`, and clickable link to inspect both the winning and losing Saga timelines.

### 2.4 Demo 2 — Duplicate Order & Payment Prevention
- **Workflow:**
  1. Use an isolated stocked SKU (`DEMO-DUP-<ts>`, `onHand: 10`) and one shared `(X-User-Id, Idempotency-Key)` pair.
  2. Fire `10` concurrent identical `POST /api/orders` requests through `api-gateway`.
  3. Drain the single created order and verify `GET /api/orders` (`totalElements === 1`), `GET /inventory/{sku}` (`onHand === 9`, exactly 1 unit deducted), and `payment-service` charge count (`1` charge, zero duplicates).
- **Measured Evidence Displayed:** HTTP status distribution (`202` vs. `200` replay vs. `429` if rate-limited), distinct `orderId` count (`1`), inventory delta (`-1`), and payment charge count (`1`).

### 2.5 Demo 3 — Payment Decline & Automatic Saga Compensation
- **Workflow:**
  1. Acquire demo mutex; set `POST /sim-gateway/admin/mode` -> `{"mode": "DECLINE"}` (strictly restored to `SUCCESS` in `finally`).
  2. Provision `DEMO-DEC-<ts>` (`onHand: 10`), submit 1 order through `api-gateway`, and wait for terminal `Cancelled`.
  3. Fetch `GET /orders/{id}/timeline` (admin) and `GET /inventory/{sku}`.
- **Measured Evidence Displayed:** Full compensation sequence (`PENDING -> INVENTORY_RESERVED -> PAYMENT_PENDING -> COMPENSATING -> CANCELLED`), `ReleaseInventory` outbox command + reply, and final `onHand = 10, reserved = 0` (zero leaked reservations).

### 2.6 Demo 4 — Payment Timeout & `UNKNOWN` Reconciliation Recovery
- **Workflow:**
  1. Acquire demo mutex; set `POST /sim-gateway/admin/mode` -> `{"mode": "CHARGE_BEFORE_TIMEOUT"}` (strictly restored to `SUCCESS` in `finally`).
  2. Submit 1 order for `DEMO-TMO-<ts>` (`onHand: 10`); observe initial `2s` gateway timeout marking payment `UNKNOWN` (never falsely `DECLINED`).
  3. Wait for `payment-service` scheduled reconciliation (15s poll) to query gateway status, transition `UNKNOWN -> CAPTURED`, emit `PaymentCharged`, and complete the Saga to `CONFIRMED`.
- **Measured Evidence Displayed:** Timeline timestamps showing initial timeout delay, reconciliation recovery, final `CONFIRMED` status, and strictly `1` financial charge.

### 2.7 Saga Timeline Inspector
- Accepts any `orderId` (auto-populated from any demo above) and calls `GET /orders/{id}/timeline` server-side with `ORDER_ADMIN_TOKEN`.
- Renders: `saga` state (`status`, `currentStep`, `correlationId`, `retryCount`, `failureReason`), chronological `statusHistory` (including compensation transitions), `processedReplies` (inbox idempotency log), and `outboxEvents` (`eventType`, `createdAt`, `publishedAt`).

### 2.8 Consistency Audit Runner
- Executes the existing read-only `tools/audit/run-consistency-audit.sh --all --sku-prefix DEMO-` (or `--sku-prefix K8S-`) via a bounded child process (no shell injection; fixed allowlisted flags only).
- Displays all 8 rules (`PASS`/`FAIL`), discrepancy counts, exit code, and raw audit output.

### 2.9 Observability & Tooling Links
Quick-access bar with live reachability checks:
- **Customer Storefront:** `http://127.0.0.1:8080/`
- **Grafana Dashboards:** `http://127.0.0.1:3001/`
- **Prometheus:** `http://127.0.0.1:9090/`
- **Kafka UI:** `http://127.0.0.1:8090/`
- **Jaeger Tracing:** `http://127.0.0.1:16686/`

---

## 3. Environment Connectivity & Operational Modes

The console supports both local execution modes via environment configuration (`.env` / `tools/demo-console/.env.example`):
1. **`kind` Cluster Mode (Default):** Public API calls go to `http://127.0.0.1:8080/api`; a helper script (`tools/demo-console/start.sh`) opens temporary `kubectl port-forward` tunnels for internal services (`order-service`, `inventory-service`, `payment-service`, `postgres`) and cleans them up on `SIGINT`/`SIGTERM`.
2. **Local JVM Mode:** Connects directly to `127.0.0.1:8080..8086`, `5436`, and `9090`.

---

## 4. Planned Directory Structure & Testing (For Next Implementation Step)

```text
tools/demo-console/
├── package.json              # Minimal deps: express (or fastify), tsx/typescript, vitest
├── start.sh                  # Guarded launcher (checks DEMO_CONSOLE_ENABLED=true, opens/cleans port-forwards)
├── server/
│   ├── index.ts              # Binds 127.0.0.1:3099 only, serves API + static UI
│   ├── config.ts             # Reads env & admin tokens server-side (never sent to browser)
│   ├── health.ts             # Aggregates /actuator/health across all 7 services
│   ├── metrics.ts            # Queries Prometheus PromQL (with /actuator/prometheus fallback)
│   ├── demos.ts              # Mutex-guarded Demos 1-4 + Saga timeline proxy
│   └── audit.ts              # Runs allowlisted tools/audit/run-consistency-audit.sh
├── public/
│   ├── index.html            # Clean single-page interview dashboard (vanilla TS/HTML/CSS or Vite)
│   ├── styles.css
│   └── app.js
└── __tests__/
    └── console.test.ts       # Vitest tests: mutex guard, finally sim-mode restore, PromQL parser, allowlisted audit runner
```

---

*Stopped per the design-only rule. Please review [p16-engineering-console.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p16-engineering-console.md) and confirm approval (or any adjustments) before we implement `tools/demo-console/`.*
