# FlashCart Engineering Demo Console (`docs/demo-console.md`)

A local-only technical interview dashboard (`tools/demo-console/`) bound strictly to **`http://127.0.0.1:3099`** that demonstrates FlashCart's distributed-systems guarantees live against the real backend without modifying the customer storefront (`frontend/`) or backend microservices.

---

## 1. Usage Instructions (Local Development Only)

### Prerequisites
- `kind-flashcart-local` cluster running with all 12 FlashCart pods (`make kind-up && make k8s-seed`).
- Optional: `make up-obs` if you want 5-minute windowed PromQL rates & p95/p99 from Prometheus (`:9090`), Grafana (`:3001`), and Jaeger (`:16686`). Without Prometheus, the console automatically scrapes live `/actuator/prometheus` endpoints directly (never fabricating metrics).

### Install & Launch
```bash
npm --prefix tools/demo-console install
DEMO_CONSOLE_ENABLED=true tools/demo-console/start.sh
# Open http://127.0.0.1:3099/
```
- `start.sh` verifies `DEMO_CONSOLE_ENABLED=true` and `kubectl config current-context == kind-flashcart-local`, reads `ORDER_ADMIN_TOKEN` and `PAYMENT_SIM_ADMIN_TOKEN` strictly on the server side from `flashcart-secrets`, opens temporary local port-forwards to internal services, and cleans them up automatically on `Ctrl+C`.

---

## 2. Verified Live Demonstration Results (2026-12-14)

Executed against `kind-flashcart-local` via `http://127.0.0.1:3099/`:

| Live Demonstration | Isolated Fixture | Measured Result | Duration |
| :--- | :--- | :--- | :--- |
| **1. Last-Item Concurrency** | `DEMO-LAST-MXN1Q48W` (`onHand=1`, `15` contenders) | **`1` Confirmed**, **`14` Cancelled (`OUT_OF_STOCK`)**, **`0` oversold**, final `onHand=0, reserved=0` | `4.90s` |
| **2. Duplicate Order & Payment Prevention** | `DEMO-DUP-MXN1Q9XE` (`10` identical concurrent `POST /orders`) | **`1 × HTTP 202` + `9 × HTTP 200` replay**, **`1` distinct order** (`Confirmed`), **`1` unit deducted** (`onHand=9`) | `4.46s` |
| **3. Payment Decline & Saga Compensation** | `DEMO-DEC-MXN1QE3J` (`sim-gateway=DECLINE`, qty `2`) | **`Cancelled`**, automatic `ReleaseInventory` compensation, **`stockRestored=true`** (`onHand=10, reserved=0`) | `3.26s` |
| **4. Payment Timeout & `UNKNOWN` Reconciliation** | `DEMO-TMO-MXN1QGWP` (`CHARGE_BEFORE_TIMEOUT`, qty `1`) | Timeout -> `UNKNOWN` -> reconciled to `CAPTURED` -> **`Confirmed`**, `onHand=9, reserved=0` | `45.88s` |
| **8-Rule Cross-Service Consistency Audit** | `--all --sku-prefix DEMO-` | **`ALL RULES PASSED (exit=0)`** across `catalog_db`, `inventory_db`, `order_db`, `payment_db` | — |

### Captured Console Screenshots

| Live Health, Telemetry & Observability Links | All 4 Live Demo Results, Saga Timeline & 8-Rule Audit |
| :---: | :---: |
| ![Overview](images/p16-demo-console-overview.png) | ![Results](images/p16-demo-console-results.png) |

---

## 3. Security & Operational Limitations

- **Local Loopback Only:** Hard-coded to bind `127.0.0.1:3099` and disabled by default (`DEMO_CONSOLE_ENABLED=true` required). Never deploy `tools/demo-console/` to Kubernetes Ingress or expose it publicly.
- **Serialized Demo Mutex:** Only one mutating demonstration executes at a time (`HTTP 409` if another demo is active) so `sim-gateway` mode toggles never race; `try/finally` always restores `sim-gateway` to `SUCCESS`.
- **Fallback Metrics Scope:** When Prometheus (`:9090`) is stopped, the console scrapes live `/actuator/prometheus` endpoints directly (showing cumulative counts and mean gateway latency instead of 5-minute PromQL rates/p95). Start `make up-obs` for full 5m windowed PromQL.
- **Data Preservation:** All demos create isolated `DEMO-*` SKUs and `demo-console-*` users without wiping or altering existing catalog, cart, or order records.
