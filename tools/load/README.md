# FlashCart k6 Load Testing Suite (`tools/load/`)

Reproducible k6 workloads targeting `api-gateway` (`http://127.0.0.1:8080`) with isolated `BENCH-*` fixtures, separate `HTTP 202` vs. terminal `Confirmed` tracking, honest `409`/`429` vs. `5xx` classification, and automated JSON + Markdown report export under `tools/load/results/`.

---

## 1. Prerequisites & Controlled Environment

- **k6** installed locally (`brew install k6`; verified with `k6 v2.4.0` on `darwin/arm64`).
- All 7 local FlashCart services running (`8080–8086`) with:
  - `api-gateway`: `SPRING_PROFILES_ACTIVE=local` (`GATEWAY_ALLOW_UNVERIFIED_USER_HEADER=true`).
  - `payment-service`: `SPRING_PROFILES_ACTIVE=sim-gateway`, `SIM_GATEWAY_DEFAULT_MODE=SUCCESS`, `SIM_GATEWAY_MIN_LATENCY_MS=20`, `SIM_GATEWAY_MAX_LATENCY_MS=100` (for capacity runs).
  - Trace sampling: `TRACING_SAMPLING_PROBABILITY=0.1` for full high-VU runs (`1.0` for small smoke/debug runs).
  - Gateway rate limits:
    - **Default profile** (for Spike rate-limit validation): `2/5` orders, `20/40` reads.
    - **Capacity profile** (for full Browse/Checkout/Hot-Item throughput):
      ```bash
      export GATEWAY_RL_READ_REPLENISH=500 GATEWAY_RL_READ_BURST=1000
      export GATEWAY_RL_ORDER_CREATE_REPLENISH=200 GATEWAY_RL_ORDER_CREATE_BURST=400
      export GATEWAY_RL_CART_WRITE_REPLENISH=300 GATEWAY_RL_CART_WRITE_BURST=600
      ```

---

## 2. Provision Isolated Fixtures (Non-Destructive)

```bash
chmod +x tools/load/lib/*.sh
RUN_ID=bench1 HOT_STOCK=100 tools/load/lib/setup-fixtures.sh
```
Creates/reuses `BENCH-BROWSE-1..3`, `BENCH-CHECKOUT-1` (`onHand=100000`), and `BENCH-HOT-<RUN_ID>` (`onHand=100`) without touching `SEED-*` products or existing user data.

---

## 3. Running Workloads

### Lightweight Smoke Mode (`SCALE=smoke`)
```bash
RUN_ID=smoke1 HOT_STOCK=5 tools/load/lib/setup-fixtures.sh
SCALE=smoke RUN_ID=smoke1 k6 run tools/load/01-browse.js
SCALE=smoke RUN_ID=smoke1 k6 run tools/load/02-checkout.js
SCALE=smoke RUN_ID=smoke1 HOT_ORDERS=10 k6 run tools/load/03-hot-item.js
tools/load/lib/verify-hot-item.sh
SCALE=smoke RUN_ID=smoke1 k6 run tools/load/04-spike.js
```

### Full Benchmark Profiles (`SCALE=full`, default)
```bash
# 1. Browse (200 VUs, 70% search / 30% product detail)
RUN_ID=full1 k6 run tools/load/01-browse.js

# 2. Checkout (10 -> 100 VUs over 5m, cart + order + terminal tracking)
RUN_ID=full1 k6 run tools/load/02-checkout.js

# 3. Hot Item (500 unique logical orders competing for 100 units)
RUN_ID=hot1 HOT_STOCK=100 tools/load/lib/setup-fixtures.sh
RUN_ID=hot1 HOT_ORDERS=500 k6 run tools/load/03-hot-item.js
tools/load/lib/verify-hot-item.sh

# 4. Spike (10 -> 300 VUs in 10s, classifies 429 separately from 5xx)
RUN_ID=spike1 k6 run tools/load/04-spike.js
```

---

## 4. Guarded Benchmark Reset

`tools/load/lib/reset-bench.sh` refuses to run unless `FLASHCART_ENV=benchmark`, `--confirm-benchmark-reset`, and a localhost `GATEWAY_URL` are all present, and only resets `BENCH-CHECKOUT-1` stock:
```bash
FLASHCART_ENV=benchmark tools/load/lib/reset-bench.sh --confirm-benchmark-reset
```
