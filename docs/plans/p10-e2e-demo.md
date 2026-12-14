# Phase 10.3 — End-to-End Order Flow Demo Script (`tools/e2e/place-order.sh`)

**Status:** Completed (Live happy-path and `--decline` E2E flows verified against all 7 local services)  
**Scope:** `tools/e2e/place-order.sh`, `docs/e2e-demo.md`, simulation-only admin control in `payment-service`, and gateway edge block in `api-gateway`

---

## 1. Why an End-to-End Gateway Demo?

Unit and Testcontainers tests verify each service in isolation, but a real checkout spans **all 7 microservices and 4 datastores**:
`api-gateway` (8080) -> `search-service` (8082 / Elasticsearch) -> `catalog-service` (8081 / Postgres) -> `cart-service` (8083 / Redis) -> `order-service` (8085 / Postgres + Kafka Outbox) -> `inventory-service` (8084 / Postgres) & `payment-service` (8086 / Postgres + Simulated Gateway) -> `GET /api/orders/{id}/events` (SSE).

A single, non-destructive `curl` + `jq` script proves that both the **happy path** (`Placed -> Processing -> Confirmed`) and the **compensation path** (`--decline`: `Placed -> Processing -> Cancelled`, restoring reserved stock with no captured charge) work end-to-end through the real API Gateway.

---

## 2. Authorized Simulation-Only `--decline` Control

Currently, `SimGatewayControl` (`@Profile("sim-gateway")`) only exposes Java methods (`setDefaultMode`, `programOutcomes`), with no HTTP endpoint. To support `--decline` safely without exposing an unauthenticated backdoor:

1. **Simulation-Profile-Only Endpoint (`payment-service`):**
   - Add `POST /sim-gateway/admin/mode` on `SimGatewayController` (which already carries `@Profile("sim-gateway")`, so it does not exist in non-simulation deployments).
   - Request body: `{"mode": "DECLINE"}` or `{"mode": "SUCCESS"}`.
   - **Fail-closed authentication:** Requires `X-Admin-Token` matching `PAYMENT_SIM_ADMIN_TOKEN` (`flashcart.payment.sim-gateway.admin-token`), compared in constant time via `MessageDigest.isEqual`. Returns `503 SIM_ADMIN_AUTH_UNCONFIGURED` if unset, `401 UNAUTHORIZED` if missing/invalid.
2. **Gateway Edge Block (`api-gateway`):**
   - Explicitly block `/sim-gateway/**` and `/api/sim-gateway/**` in `EdgeAccessControlFilter` (`403 ENDPOINT_FORBIDDEN`) as defense in depth.
3. **Automatic Restoration in `place-order.sh`:**
   - When `--decline` is passed, `place-order.sh` validates `PAYMENT_SIM_ADMIN_TOKEN` is set, calls `POST /sim-gateway/admin/mode` with `{"mode":"DECLINE"}`, and registers a bash `trap ... EXIT` that **always restores** `{"mode":"SUCCESS"}` on normal exit, failure, or `Ctrl-C`.

---

## 3. Script Workflow (`tools/e2e/place-order.sh`)

### CLI Options & Environment Variables

| Flag / Env Var | Default | Purpose |
| :--- | :--- | :--- |
| `--gateway-url` / `GATEWAY_URL` | `http://127.0.0.1:8080` | Public API Gateway base URL |
| `--user-id` / `USER_ID` | `demo-user` | `X-User-Id` identity (requires gateway `local` profile or `GATEWAY_ALLOW_UNVERIFIED_USER_HEADER=true`) |
| `--query` | `""` (empty -> `match_all`) | Search query passed to `GET /api/search` |
| `--product-id` | *(auto-discovered)* | Optional specific product UUID (skips search discovery) |
| `--quantity` | `1` | Item quantity to add and order (`1–99`) |
| `--mode` | `sse` | Monitoring mode: `sse` (default, with ETag poll fallback) or `poll` (`GET /api/orders/{id}/status` + `If-None-Match`) |
| `--timeout` | `60` | Maximum seconds to wait for terminal order status |
| `--decline` | `false` | Forces simulated payment decline via authorized `PAYMENT_SIM_ADMIN_TOKEN` and verifies compensation |
| `--inventory-url` / `INVENTORY_URL` | `http://127.0.0.1:8084` | Direct internal URL for read-only stock discovery & post-order verification |
| `--payment-url` / `PAYMENT_URL` | `http://127.0.0.1:8086` | Direct internal URL for post-order payment verification & `--decline` sim control |

### Step-by-Step Execution

1. **Dependency & Health Verification (Exit `1` / `2`):**
   - Verify `curl` and `jq` are installed.
   - Check `/actuator/health` on `api-gateway` (`8080`), `catalog-service` (`8081`), `search-service` (`8082`), `cart-service` (`8083`), `inventory-service` (`8084`), `order-service` (`8085`), and `payment-service` (`8086`). Fail fast with exit code `2` if any required service is not `UP`.
2. **Discover an `ACTIVE` Product with Provisioned Inventory (Exit `3`):**
   - Query `GET $GATEWAY_URL/api/search?q=<query>&size=20` (unless `--product-id` is given).
   - For candidate products, check `GET $INVENTORY_URL/inventory/{sku}` (read-only; never modifies or resets stock) until one has `available >= quantity`.
   - Record baseline `onHand`, `reserved`, and `available`.
   - Fetch authoritative pricing from `GET $GATEWAY_URL/api/catalog/products/{productId}` (confirming `status == "ACTIVE"`, `priceCents`, and `currency`).
3. **Add to Cart Through Gateway (Exit `4`):**
   - `POST $GATEWAY_URL/api/cart/items` with `X-User-Id: $USER_ID`, unique `Idempotency-Key: cart-<uuid>`, and `{"productId": ..., "quantity": ...}`.
4. **Create Order Through Gateway (Exit `4`):**
   - If `--decline`, set simulated gateway mode to `DECLINE` (with `EXIT` trap restoring `SUCCESS`).
   - `POST $GATEWAY_URL/api/orders` with `X-User-Id: $USER_ID`, unique `Idempotency-Key: order-<uuid>`, and authoritative `{"currency": ..., "items": [{"productId": ..., "quantity": ..., "expectedUnitPriceCents": ...}]}`.
   - Assert `202 Accepted` and extract `orderId`.
5. **Monitor Public Status Until Terminal State (Exit `5` on timeout):**
   - **SSE mode (default):** `curl -sS -N --max-time "$TIMEOUT"` on `GET $GATEWAY_URL/api/orders/$ORDER_ID/events` with `X-User-Id` and `Accept: text/event-stream`, parsing `id:` and `data:` lines and printing `[<timestamp>] id=<seq> status=<PublicOrderStatus> — <message>` until `Confirmed` or `Cancelled`. If the SSE connection ends before a terminal state, fall back to bounded `ETag` polling until terminal or timeout.
   - **Poll mode (`--mode poll`):** Bounded loop calling `GET $GATEWAY_URL/api/orders/$ORDER_ID/status` with `If-None-Match`, printing transitions on `200` and skipping unchanged `304` responses.
6. **Verify Post-Order Invariants (Exit `6` on mismatch, `0` on success):**
   - **Happy path (`--decline` false):**
     - Public status == `Confirmed`.
     - `GET $PAYMENT_URL/payments/orders/$ORDER_ID` -> `status == "CAPTURED"`.
     - `GET $INVENTORY_URL/inventory/$SKU` -> `onHand == beforeOnHand - quantity` and `reserved == beforeReserved`.
   - **Declined path (`--decline` true):**
     - Public status == `Cancelled`.
     - `GET $PAYMENT_URL/payments/orders/$ORDER_ID` -> `status == "DECLINED"` (no `CAPTURED` charge retained).
     - `GET $INVENTORY_URL/inventory/$SKU` -> `onHand == beforeOnHand` and `reserved == beforeReserved` (full stock restored).

### Meaningful Exit Codes

| Exit Code | Meaning |
| :--- | :--- |
| `0` | Expected terminal outcome (`Confirmed` or `Cancelled`) and all stock/payment invariants verified |
| `1` | Invalid CLI arguments or missing local tools (`curl`, `jq`) |
| `2` | One or more required services are unhealthy / unreachable |
| `3` | No `ACTIVE` product with sufficient provisioned inventory found |
| `4` | Cart or order API request failed |
| `5` | Timed out waiting for terminal order status |
| `6` | Unexpected terminal status or failed stock/payment invariant check |

---

## 4. File List

### Added Files
1. `tools/e2e/place-order.sh` — executable `curl` + `jq` end-to-end demo script.
2. `docs/e2e-demo.md` — prerequisites, service startup commands, non-destructive inventory provisioning note (if no SKU has stock yet), and runnable happy-path / `--decline` demo commands.

### Modified Files
1. `payment-service/src/main/java/com/flashcart/payment/gateway/sim/SimGatewayProperties.java` — add optional `adminToken` property (`flashcart.payment.sim-gateway.admin-token`).
2. `payment-service/src/main/java/com/flashcart/payment/gateway/sim/SimGatewayController.java` — add fail-closed `POST /sim-gateway/admin/mode` endpoint (`@Profile("sim-gateway")` only).
3. `payment-service/src/main/resources/application.yml` — bind `flashcart.payment.sim-gateway.admin-token: ${PAYMENT_SIM_ADMIN_TOKEN:}`.
4. `payment-service/src/test/java/com/flashcart/payment/SimGatewayIntegrationTest.java` — add focused test verifying `POST /sim-gateway/admin/mode` returns `401` on invalid token and `200` on valid token, and switches charge outcomes deterministically.
5. `api-gateway/src/main/java/com/flashcart/gateway/filter/EdgeAccessControlFilter.java` — block `/sim-gateway/**` and `/api/sim-gateway/**` with `403 ENDPOINT_FORBIDDEN`.

---

## 5. Verification Plan

1. **Focused unit/integration tests** for the new simulation admin endpoint (`payment-service`) and gateway edge block (`api-gateway`).
2. **Syntax check:** `bash -n tools/e2e/place-order.sh`.
3. **Live local end-to-end execution** against all 7 real services running locally:
   - Run `tools/e2e/place-order.sh` (happy path) -> verify `Placed -> Processing -> Confirmed`, `CAPTURED` payment, and committed inventory decrement.
   - Run `PAYMENT_SIM_ADMIN_TOKEN=... tools/e2e/place-order.sh --decline` -> verify `Placed -> Processing -> Cancelled`, `DECLINED` payment (no charge retained), and full stock restoration.
   - Stop any temporary local service processes started for the demo cleanly after verification (preserving all database/index data).
