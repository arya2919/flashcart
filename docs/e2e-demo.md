# FlashCart End-to-End Demo Guide

`tools/e2e/place-order.sh` runs a full customer checkout through `api-gateway` (`8080`) using `curl` and `jq`, exercising all 7 microservices (`api-gateway`, `catalog-service`, `search-service`, `cart-service`, `inventory-service`, `order-service`, `payment-service`) and verifying final order, inventory, and payment invariants without modifying or resetting existing data.

---

## 1. Prerequisites

1. **CLI tools:** `curl`, `jq`, and `uuidgen` (standard on macOS).
2. **Docker Compose infrastructure running and healthy:**
   - PostgreSQL (`5436`), Redis (`6381`), Kafka (`9094`), Elasticsearch (`9200`).
3. **All 7 FlashCart services running locally:**
   - `api-gateway` (`8080`) with `SPRING_PROFILES_ACTIVE=local` (or `GATEWAY_ALLOW_UNVERIFIED_USER_HEADER=true`) so local `X-User-Id` headers are forwarded.
   - `catalog-service` (`8081`), `search-service` (`8082`), `cart-service` (`8083`), `inventory-service` (`8084`), `order-service` (`8085`).
   - `payment-service` (`8086`) with `SPRING_PROFILES_ACTIVE=sim-gateway` and `PAYMENT_SIM_ADMIN_TOKEN=<dev-token>` (required only if using `--decline`).
4. **Provisioned inventory for at least one `ACTIVE` indexed product:**
   - `place-order.sh` searches `/api/search` and inspects `GET /inventory/{sku}` (read-only) to select an `ACTIVE` product with `available >= quantity`.
   - If you need to provision stock for an existing SKU non-destructively:
     ```bash
     curl -X PUT http://127.0.0.1:8084/inventory/<SKU> \
       -H "Content-Type: application/json" \
       -d '{"onHand": 25}'
     ```

---

## 2. Runnable Demo Commands

### Happy Path (SSE Streaming)
```bash
tools/e2e/place-order.sh --user-id demo-user --quantity 1
```

### Happy Path (ETag Polling Mode)
```bash
tools/e2e/place-order.sh --user-id demo-user --mode poll --quantity 1
```

### Declined Payment & Saga Compensation (`--decline`)
```bash
PAYMENT_SIM_ADMIN_TOKEN=dev-sim-secret \
  tools/e2e/place-order.sh --decline --user-id demo-user --quantity 1
```
- Uses the `@Profile("sim-gateway")`-only, fail-closed `POST /sim-gateway/admin/mode` endpoint on `payment-service` (`8086`).
- Always restores `SUCCESS` mode in a bash `EXIT` trap before exiting.
- Verifies final status `Cancelled`, `payment.status == DECLINED` (no captured charge), and full stock restoration (`onHand` and `reserved` back to pre-order values).

---

## 3. Exit Codes

| Exit Code | Meaning |
| :--- | :--- |
| `0` | Expected terminal status and all inventory/payment invariants verified |
| `1` | Invalid CLI arguments or missing `curl`/`jq` |
| `2` | One or more required services are unhealthy |
| `3` | No `ACTIVE` product with sufficient provisioned inventory found |
| `4` | Cart or order API call failed |
| `5` | Timed out waiting for terminal order status |
| `6` | Unexpected terminal status or post-order invariant violation |

---

## 4. Verified Local E2E Evidence (Phase 10 Closure)

Executed against all 7 local services (`8080–8086`) through `api-gateway` with PostgreSQL, Redis, Kafka, and Elasticsearch running locally:

- **Happy Path (`tools/e2e/place-order.sh --user-id demo-user --quantity 1`):**
  - Product `SEED-10000` (`42556 EUR`), order `3d236494-6e54-4ae5-a8f1-8d9287e889e7` (`HTTP 202`).
  - SSE stream: `Placed (id=15)` -> `Processing (id=16)` -> `Confirmed (id=19)` in ~3.1s.
  - Verified invariants: `onHand: 8 -> 7`, `reserved: 0 -> 0`, `payment: CAPTURED` (`exit 0`).
- **Declined Payment (`PAYMENT_SIM_ADMIN_TOKEN=... tools/e2e/place-order.sh --decline --user-id demo-user --quantity 1`):**
  - Product `SEED-10000`, order `6bdd0ac7-e74c-4a35-8ff0-0a22fb2aed14` (`HTTP 202`).
  - SSE stream: `Placed (id=20)` -> `Processing (id=21)` -> `Cancelled (id=23)` in ~4.3s.
  - Verified invariants: `onHand: 7 -> 7`, `reserved: 0 -> 0`, `payment: DECLINED` (no captured charge), sim-gateway mode restored to `SUCCESS` via `EXIT` trap (`exit 0`).
