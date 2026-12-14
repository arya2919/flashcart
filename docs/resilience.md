# FlashCart — Resilience, Timeouts, Rate Limiting & Fallback Architecture (`docs/resilience.md`)

> **Status:** Approved & Finalized (Phase 9).  
> **Scope:** Authoritative reference for FlashCart's edge rate limiting, inter-service timeouts, retries, circuit breakers, bulkheads, and stale-read fallback across `api-gateway`, `cart-service`, `order-service`, `payment-service`, and `search-service`.  
> **Evidence Basis:** Every class name, timeout, retry count, and test outcome below reflects the actual Phase 9 codebase. Theoretical failure-amplification examples and production tightening targets are explicitly labeled as **Theoretical** or **Estimate**.

---

## 1. End-to-End Resilience Policy Matrix (Actual Configuration)

| Layer / Caller -> Target | Implementation | Connect / Read / Overall Timeout | Retries | Circuit Breaker | Bulkhead | Fallback / Outage Policy |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **`api-gateway` -> Downstream Services** | `GatewayRoutesConfig`, Netty `HttpClient` (`application.yml`) | `500ms` connect / `6s` response | **`0` retries** (anti-stacking) | None at edge (delegated to callers) | Netty non-blocking event loop + Redis rate limiter | `502` / `503` / `504` RFC 7807 `ProblemDetail` (`GatewayProblemDetailExceptionHandler`) |
| **`api-gateway` -> Redis (Rate Limiter)** | `RateLimitingGatewayFilterFactory` (`ReactiveStringRedisTemplate` + `request_rate_limiter.lua`) | `250ms` reactive timeout | `0` retries | N/A | Non-blocking Lettuce | **Fail-closed (`503`)** on `POST /api/orders` & catalog writes; **Fail-open** on reads & cart writes |
| **`cart-service` -> `catalog-service`** | `RestCatalogClient`, `CatalogResilienceConfig` | `500ms` connect / `2000ms` read / `5000ms` deadline | Max **`3` attempts** (exp `100ms * 2^n` + `0.5` jitter) on `5xx`/timeout/`429` only | `COUNT_BASED`, window=`20`, minCalls=`20`, failureRate=`50%`, open=`10s`, halfOpen=`3` | `25` concurrent calls (`maxWait=0ms`) | **`GET /cart` reads only:** bounded LKG (`cart:product:lkg:{id}`, `900s` max staleness) with **`stale: true`**. **Mutations (`POST`/`PUT`):** fail fast `503` |
| **`order-service` -> `catalog-service`** | `CatalogClient`, `CatalogResilienceConfig` | `500ms` connect / `2000ms` read / `5000ms` deadline | Max **`3` attempts** (exp `100ms * 2^n` + `0.5` jitter) on `5xx`/timeout/`429` only | `COUNT_BASED`, window=`20`, minCalls=`20`, failureRate=`50%`, open=`10s`, halfOpen=`3` | `25` concurrent calls (`maxWait=0ms`) | **None (authoritative checkout):** fail fast `503 CATALOG_UNAVAILABLE`; never uses stale prices |
| **`payment-service` -> Simulated Gateway** | `PaymentGatewayClient` (`application.yml`) | `500ms` connect / `2000ms` read | **`1` attempt** (NO in-request retries) | N/A (reconciliation-driven) | Bounded HTTP pool | Ambiguous timeout/`5xx` -> `UNKNOWN` + `PaymentReconciliationService` (Phase 6) |
| **`search-service` -> `catalog-service`** | `RestCatalogExportClient` (admin reindex only) | `5000ms` connect / `15000ms` read | `1` attempt (admin job) | N/A | Single-instance reindex lock | Job marked `FAILED`; previous ES alias preserved |

---

## 2. Retry Amplification vs. FlashCart's Single-Layer Retry Ownership

### 2.1 Theoretical Anti-Pattern vs. Actual Architecture

```mermaid
flowchart TD
    subgraph AntiPattern["Theoretical Anti-Pattern: Stacked Retries (3 x 3 x 3 = 27x Load)"]
        C1["Client (3x retry)"] -->|"3 calls"| G1["API Gateway (3x retry)"]
        G1 -->|"9 calls"| O1["Order Service (3x retry)"]
        O1 -->|"27 calls"| CAT1["Catalog Service (Overloaded)"]
    end

    subgraph Actual["FlashCart Actual Design: Single-Layer Retry Ownership (Max 3x)"]
        C2["Client (Idempotency-Key)"] -->|"1 call"| G2["API Gateway (0 HTTP retries, 6s timeout)"]
        G2 -->|"1 call"| O2["Order/Cart Service (Retry 3x -> CB -> Bulkhead 25, 5s deadline)"]
        O2 -->|"Max 3 calls (0 if CB OPEN)"| CAT2["Catalog Service"]
    end
```

### 2.2 Decorator Execution Order & Exception Classification
In both `cart-service` (`RestCatalogClient`) and `order-service` (`CatalogClient`), decorators compose as:
`Retry (outer)` -> `CircuitBreaker` -> `Bulkhead (25)` -> `Deadline Check + RestClient (inner)`.
- **Transient failures** (`ResourceAccessException`, `HttpServerErrorException`, HTTP `429`): recorded by `CircuitBreaker` and retried up to `3` total attempts while within `overallDeadlineMs = 5000ms`.
- **Short-circuit / saturation failures** (`CallNotPermittedException`, `BulkheadFullException`): explicitly **ignored by `Retry`** so an OPEN circuit breaker or saturated bulkhead fails fast in `< 1ms` with zero retries.
- **Business errors** (`404 Not Found` -> `422 PRODUCT_NOT_FOUND`/`PRODUCT_UNAVAILABLE`, `409` price/currency drift): **neither retried nor recorded as circuit-breaker failures**, preventing invalid user input from opening the breaker.

### 2.3 End-to-End Timeout Budget (Nested Budgets)
Downstream deadlines are strictly nested inside upstream timeouts so a caller never times out prematurely while a healthy retry is about to succeed:
- **Inner HTTP attempt (`cart-service` / `order-service` -> `catalog-service`):** `500ms` connect + `2000ms` read.
- **Service-level overall deadline:** `5000ms` across up to `3` attempts (`100ms` + `200ms` exponential jitter backoff between attempts).
- **Edge gateway timeout (`api-gateway`):** `250ms` Redis rate-limit timeout + `500ms` downstream connect + `6000ms` response timeout (`>= 1000ms` headroom above the `5000ms` downstream deadline).

---

## 3. Redis Rate-Limiter Failure Policy (`api-gateway`)

Implemented in [RateLimitingGatewayFilterFactory.java](file:///Users/arya/Desktop/FlashKart/api-gateway/src/main/java/com/flashcart/gateway/ratelimit/RateLimitingGatewayFilterFactory.java) and [TrustedRateLimitKeyResolver.java](file:///Users/arya/Desktop/FlashKart/api-gateway/src/main/java/com/flashcart/gateway/ratelimit/TrustedRateLimitKeyResolver.java):

| Route Tier | Policy (`replenish` / `burst`) | Redis Outage Policy | Response on Outage | Metric Emitted |
| :--- | :---: | :---: | :--- | :--- |
| Public Reads (`catalog`, `search`, `cart-read`, `orders-read`) | `20 req/s` / `40` | **Fail-Open** | Request forwarded (`200`) | `gateway_rate_limiter_errors_total{action="fail_open"}` |
| Cart Writes (`POST`/`PUT`/`DELETE /api/cart/**`) | `10 req/s` / `20` | **Fail-Open** | Request forwarded | `gateway_rate_limiter_errors_total{action="fail_open"}` |
| Order Creation (`POST /api/orders`) | `2 req/s` / `5` | **Fail-Closed** | `503` `ProblemDetail` (`RATE_LIMITER_UNAVAILABLE`) | `gateway_rate_limiter_errors_total{action="fail_closed"}` |
| Catalog Writes (`POST`/`PUT`/`PATCH`/`DELETE /api/catalog/**`) | `5 req/s` / `10` | **Fail-Closed** | `503` `ProblemDetail` (`RATE_LIMITER_UNAVAILABLE`) | `gateway_rate_limiter_errors_total{action="fail_closed"}` |

- **Why direct Lua execution:** Spring Cloud Gateway's default `RedisRateLimiter.isAllowed(...)` catches Redis exceptions internally and returns `allowed=true`. Executing `RedisRateLimiter.REDIS_SCRIPT_NAME` directly via `ReactiveStringRedisTemplate` with `.timeout(250ms)` scoped strictly around the Redis call ensures fail-closed routes genuinely reject with `503` during Redis outages without misclassifying downstream `502`/`504` errors as Redis failures.
- **Anti-spoofing:** Default profile ignores client-supplied `X-User-Id` and `X-Forwarded-For` (unless peer IP is in `trusted-proxies`), pinning anonymous clients to their actual TCP peer IP.

---

## 4. Stale Cart Fallback vs. Authoritative Checkout Validation

- **Two-tier Redis snapshot in [CatalogProductCache.java](file:///Users/arya/Desktop/FlashKart/cart-service/src/main/java/com/flashcart/cart/catalog/CatalogProductCache.java):**
  1. Primary snapshot: `cart:product:{productId}` (`60s + 0..6s` jitter TTL) — serves fresh hits (`stale: false`).
  2. Bounded Last-Known-Good (LKG): `cart:product:lkg:{productId}` (`900s` / **15-minute explicit max staleness**). Deleted immediately on authoritative `404` so deactivated/deleted products cannot be resurrected as stale.
- **`GET /cart` Reads (`getProductsForRead`):** If primary cache misses and `catalog-service` fails (transient error, OPEN circuit breaker, or saturated bulkhead), serves `cart:product:lkg:{productId}` with **`stale: true`** on both `CartItemResponse` and `CartResponse`, recording `cart_catalog_cache_requests_total{outcome="stale_fallback"}`. Once LKG expires past 15 minutes, returns `503 CATALOG_UNAVAILABLE`.
- **Authoritative Mutations & Checkout (`POST/PUT /cart/items`, `POST /orders`):** Never consult `cart:product:lkg:{productId}`. If `catalog-service` is unavailable or the circuit breaker is OPEN, they fail fast with `503 CATALOG_UNAVAILABLE` so customers are never charged stale prices.

---

## 5. Metrics & Measured Recovery Evidence

All evidence below is **measured** from automated Testcontainers + WireMock suites (zero fabricated numbers):

| Scenario | Test Class | Measured Outcome |
| :--- | :--- | :--- |
| **Transient `503` Retry Recovery (`3` attempts)** | `CartResilienceIntegrationTest`, `OrderCatalogResilienceIntegrationTest` | Attempts 1 & 2 failed (`503`); attempt #3 succeeded (`200`/`202`); WireMock verified exact **`3` requests**; `resilience4j_retry_calls_total` recorded. |
| **Business `404` Isolation** | `CartResilienceIntegrationTest`, `OrderCatalogResilienceIntegrationTest` | Returned `422` after exact **`1` WireMock call**; circuit breaker remained `CLOSED`. |
| **Breaker `CLOSED -> OPEN -> HALF_OPEN -> CLOSED`** | `CartResilienceIntegrationTest` (`7.333 s`), `OrderCatalogResilienceIntegrationTest` (`3.738 s`) | `6` transient failures (`503` + `700ms` timeout > `400ms` read timeout) opened breaker; subsequent mutation/checkout failed fast `503` with **`0` HTTP calls**; after `600ms` open duration + `3` successful probes, breaker returned to `CLOSED`. |
| **Bounded Stale Fallback (`GET /cart`)** | `CartResilienceIntegrationTest`, `CartApiIntegrationTest` | With breaker OPEN and primary 60s cache evicted, `GET /cart` returned **`200 OK` with `stale: true`** and `outcome="stale_fallback"`; after evicting LKG (simulating `> 15m` max staleness), `GET /cart` returned `503 CATALOG_UNAVAILABLE`. |
| **Bulkhead Saturation** | `CartResilienceIntegrationTest` | 4 concurrent slow calls against `maxConcurrentCalls=2` rejected excess calls immediately with `503` (`BulkheadFullException`). |
| **Redis Rate Limit & Outage** | `RateLimitingIntegrationTest`, `RateLimitingLocalUserBucketsIntegrationTest`, `RateLimitingRedisOutageIntegrationTest` | `POST /api/orders` (`2/s, burst 5`) rejected excess with `429` + `Retry-After: 1` + `ProblemDetail` despite rotating spoofed headers; `GET /api/catalog/products` (`20/s, burst 40`) yielded `60` `200`s and `15` `429`s across 75 rapid requests; closed Redis port yielded `503` fail-closed on `POST /api/orders` and `200` fail-open on `GET /api/catalog/products`. |

---

## 6. Which Setting Should Be Tightened First in Production & Why *(Estimate)*

**Tighten `read-timeout-ms` (`2000ms` -> `500–800ms`) and `overall-deadline-ms` (`5000ms` -> `2000ms`) on `cart-service` and `order-service` catalog calls first**—after collecting 1–2 weeks of real production p99 latency histograms (`http_server_requests_seconds` on `catalog-service`).

**Why tighten read timeout before bulkheads or circuit-breaker thresholds:**
1. **Direct Thread-Pool Protection:** Under a slow-hanging `catalog-service` (e.g., PostgreSQL lock contention), a `2000ms` read timeout × `3` attempts holds a caller thread for up to `5s`. Cutting `read-timeout-ms` to `500ms` (~`3–5x` real p99 for a primary-key Postgres lookup) releases caller threads **4x faster** and reduces bulkhead (`25` permits) saturation dramatically.
2. **Faster Failure Detection:** Shorter read timeouts feed the 20-call circuit-breaker window faster during a gray failure, tripping to `OPEN` and activating `GET /cart` stale LKG fallback seconds earlier.
3. **Avoids Premature False Opens:** Lowering the circuit-breaker `failureRateThreshold` (e.g., below `50%`) or shrinking `minimumNumberOfCalls` (below `20`) before tightening timeouts increases false-positive breaker trips on minor noise without fixing slow thread buildup.
