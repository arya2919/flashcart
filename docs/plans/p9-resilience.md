# Phase 9 — Inter-Service Resilience4j & Stale Fallback Plan (`p9-resilience`)

> **Status:** Completed — Resilience4j retry/circuit-breaker/bulkhead integration across `cart-service` and `order-service`, bounded LKG (`stale: true`) fallback on `GET /cart` reads only, timeout alignment across `api-gateway` and `payment-service`, and WireMock + Testcontainers verification complete.  
> **Depends On:** Completed Phases 3, 5, 6, 9.1, and 9.2 (`cart-service`, `order-service`, `payment-service`, `search-service`, `api-gateway`).  
> **Goal:** Audit all synchronous inter-service HTTP calls, apply shared Resilience4j defaults (timeouts, bounded retries with exponential backoff + jitter, circuit breakers, bulkheads, and clean transient-vs-business error classification) with service-specific overrides, and add bounded last-known-good (`stale: true`) fallback for `GET /cart` reads only.

---

## 1. Audit of All Synchronous Inter-Service HTTP Calls

| Caller -> Target | Client Class | Operation(s) | Idempotent? | Current Timeouts | Planned Resilience Policy (Shared Default / Override) |
| :--- | :--- | :--- | :---: | :--- | :--- |
| **`cart-service` -> `catalog-service`** | `RestCatalogClient` | `GET /products/{id}` (read & mutation validation) | Yes | `connect=2s, read=3s` | **Shared default:** `connect=500ms, read=2s`, `deadline=5s`, Retry (`3` total attempts, exp backoff `100ms * 2^n` + jitter), CircuitBreaker (`50%`, window/min `20`, open `10s`, `3` half-open probes), Bulkhead (`25` concurrent). **Stale LKG fallback (`stale: true`) on `GET /cart` reads ONLY; fail-fast `503` on mutations.** |
| **`order-service` -> `catalog-service`** | `CatalogClient` | `GET /products/{id}` (authoritative checkout price/status check) | Yes | `connect=2s, read=3s` | **Shared default:** `connect=500ms, read=2s`, `deadline=5s`, Retry (`3` total attempts, exp backoff + jitter), CircuitBreaker (`50%`, window/min `20`, open `10s`, `3` half-open), Bulkhead (`25` concurrent). **No stale fallback** (authoritative checkout fails fast with `503 CATALOG_UNAVAILABLE`). |
| **`payment-service` -> Sim Gateway** | `PaymentGatewayClient` | `POST /charges`, `POST /refunds`, `GET /charges/{key}`, `GET /refunds/{key}` | Keyed (`charge:{orderId}`) | `connect=1s, read=2s` | **Service override (Preserved):** `connect=500ms, read=2s`, **NO in-request retries (`1` attempt)** on `POST` charges/refunds—ambiguous timeouts/5xx must transition to `UNKNOWN` and hand off to `PaymentReconciliationService` (prevents stacked retries and preserves Phase 6 crash/timeout semantics). |
| **`search-service` -> `catalog-service`** | `RestCatalogExportClient` | `GET /internal/products/export`, `/export/counts` (admin reindex only) | Yes | `connect=5s, read=15s` | **Service override (Preserved):** Background admin bulk export (500-row pages); keep `read=15s` override, no stacked retries. |
| **`api-gateway` -> Downstream Services** | Reactive Netty `HttpClient` | Public proxy routes | Mixed (`GET`/`POST`) | `connect=2s, response=5s` | **Anti-stacking rule:** `connect=500ms`, `response=6s` (bounds total request > `5s` downstream deadline), **ZERO automatic HTTP retries at gateway** (prevents `3 x 3 = 9x` retry amplification across layers). |

---

## 2. Shared Resilience4j Policy & Error Classification

### 2.1 Policy Parameters (Configurable per Service, Shared Defaults)
- **HTTP Timeouts & Deadline:** `connectTimeoutMs = 500`, `readTimeoutMs = 2000`, `overallDeadlineMs = 5000` (aborts remaining retry attempts if overall request budget is exhausted).
- **Retry (Safe Idempotent Calls Only):** `maxAttempts = 3` (1 initial + 2 retries), exponential backoff `initialIntervalMs = 100`, `multiplier = 2.0`, randomized jitter factor `0.5` (`IntervalFunction.ofExponentialRandomBackoff`).
- **Circuit Breaker:** `COUNT_BASED`, `slidingWindowSize = 20`, `minimumNumberOfCalls = 20`, `failureRateThreshold = 50.0f`, `waitDurationInOpenState = 10s`, `permittedNumberOfCallsInHalfOpenState = 3`, `automaticTransitionFromOpenToHalfOpenEnabled = true`.
- **Bulkhead (`SemaphoreBulkhead`):** `maxConcurrentCalls = 25` per service instance, `maxWaitDuration = 0ms` (immediate rejection on saturation to protect caller threads).

### 2.2 Decorator Execution Order & Exception Classification
- **Order:** `Retry` (outer) -> `CircuitBreaker` -> `Bulkhead` -> `RestClient` HTTP call (inner), with overall deadline check before each retry attempt.
- **Transient Failures (Recorded by CircuitBreaker & Retried):**
  - `ResourceAccessException` (connect/read timeout, connection refused), `HttpServerErrorException` (`5xx`), `HttpClientErrorException.TooManyRequests` (`429`).
- **Short-Circuit / Saturation Failures (NEVER Retried):**
  - `CallNotPermittedException` (circuit OPEN -> immediate fail-fast `< 1ms`), `BulkheadFullException` (bulkhead saturated -> immediate fail-fast).
- **Business Errors (NEVER Retried & NEVER Recorded as Breaker Failures):**
  - `404 Not Found` (`PRODUCT_NOT_FOUND`), `400`/`409`/`422` (`PRODUCT_INACTIVE`, `PRICE_MISMATCH`, `CURRENCY_MISMATCH`). A wave of unknown product IDs cannot trip the catalog circuit breaker.

---

## 3. Bounded Last-Known-Good (`stale: true`) Fallback for `GET /cart`

1. **Storage:** Whenever `CatalogProductCache` caches a fresh positive snapshot in `cart:product:{id}` (`60s + jitter` TTL), it also writes a bounded last-known-good copy in **`cart:product:lkg:{id}`** with a configurable TTL (`lkgTtlSeconds = 900` / 15 minutes). Authoritative `404` negative sentinels are **never** written to LKG (and clear any stale LKG entry for that product so deactivated/deleted items don't linger as stale).
2. **Read Fallback (`GET /cart` ONLY):**
   - When `CatalogProductCache.getProducts(...)` encounters a transient catalog failure, open circuit breaker, or saturated bulkhead, it looks up `cart:product:lkg:{id}` in Redis.
   - If a valid LKG snapshot exists: returns the snapshot flagged **`stale = true`** (`CartItemResponse.stale = true`, `CartResponse.stale = true`), incrementing `cart_catalog_cache_requests_total{outcome="stale_fallback"}` (kept separate from `hit`/`miss` so cache hit-ratio semantics remain clean!).
   - If no LKG snapshot exists: preserves existing graceful degradation (`available = false, stale = false, unitPriceCents = null`).
3. **Authoritative Mutations & Checkout (`POST/PUT /cart/items`, `POST /orders`):**
   - **NEVER** consult `cart:product:lkg:{id}` and **NEVER** accept stale prices. If `catalog-service` is unavailable or circuit is OPEN, mutations fail cleanly with `503 CATALOG_UNAVAILABLE`.

---

## 4. Metrics Exposed
- Standard Resilience4j Micrometer binders (`TaggedCircuitBreakerMetrics`, `TaggedRetryMetrics`, `TaggedBulkheadMetrics`) exported on `/actuator/prometheus` in `cart-service` and `order-service`:
  - `resilience4j_circuitbreaker_state`, `resilience4j_circuitbreaker_calls_seconds`, `resilience4j_circuitbreaker_failure_rate`
  - `resilience4j_retry_calls_total`
  - `resilience4j_bulkhead_available_concurrent_calls`, `resilience4j_bulkhead_max_allowed_concurrent_calls`
- `cart_catalog_cache_requests_total{outcome="stale_fallback"}` for stale LKG fallbacks on `GET /cart`.

---

## 5. File List

### Modified Files (12)
1. `pom.xml` — add Resilience4j `2.3.0` dependency management (`resilience4j-circuitbreaker`, `resilience4j-retry`, `resilience4j-bulkhead`, `resilience4j-micrometer`).
2. `cart-service/pom.xml` & `order-service/pom.xml` — add Resilience4j dependencies.
3. `cart-service/src/main/resources/application.yml` & `order-service/src/main/resources/application.yml` — update catalog timeouts (`connect=500ms, read=2000ms`) + Resilience4j defaults (`flashcart.*.resilience.*`).
4. `api-gateway/src/main/resources/application.yml` — align `connect-timeout=500` and `response-timeout=6s` (avoiding gateway retries).
5. `payment-service/src/main/resources/application.yml` — align `connect-timeout-ms=500` (preserving `read-timeout-ms=2000` and Phase 6 reconciliation).
6. `cart-service/src/main/java/com/flashcart/cart/config/CartProperties.java` & `order-service/src/main/java/com/flashcart/order/config/OrderProperties.java` — add typed `Resilience` properties (`overallDeadlineMs`, `retryMaxAttempts`, `retryInitialWaitMs`, `cbWindowSize`, `cbMinCalls`, `cbFailureRateThreshold`, `cbOpenDurationMs`, `cbHalfOpenCalls`, `bulkheadMaxConcurrentCalls`, `lkgTtlSeconds`).
7. `cart-service/src/main/java/com/flashcart/cart/catalog/RestCatalogClient.java` & `order-service/src/main/java/com/flashcart/order/client/CatalogClient.java` — decorate `GET /products/{id}` with Resilience4j Retry + CircuitBreaker + Bulkhead + overall deadline + Prometheus metrics.
8. `cart-service/src/main/java/com/flashcart/cart/catalog/CatalogProductCache.java`, `CartService.java`, `CartItemResponse.java`, `CartResponse.java` — add `cart:product:lkg:{id}` bounded LKG fallback (`stale: true`) on `GET /cart` reads only; preserve authoritative mutation validation.
9. `docs/metrics.md` & `docs/plans/p9-resilience.md` — document Resilience4j & `stale_fallback` metrics and mark plan `Completed`.

### New Files (4)
10. `cart-service/src/main/java/com/flashcart/cart/catalog/CatalogResilienceConfig.java` (wires `CircuitBreaker`, `Retry`, `Bulkhead` + Micrometer binders)
11. `order-service/src/main/java/com/flashcart/order/client/CatalogResilienceConfig.java` (wires `CircuitBreaker`, `Retry`, `Bulkhead` + Micrometer binders)
12. `cart-service/src/test/java/com/flashcart/cart/CartResilienceIntegrationTest.java` (WireMock + Redis Testcontainer: timeout, 3-attempt retry recovery, 404 business error not tripping breaker, 20-call failure opening breaker -> `stale: true` LKG fallback on `GET /cart` -> `503` on `POST /cart/items`, half-open probe recovery, 25-call bulkhead saturation, Prometheus metrics)
13. `order-service/src/test/java/com/flashcart/order/OrderCatalogResilienceIntegrationTest.java` (WireMock + PostgreSQL Testcontainer: 3-attempt retry recovery on transient 503, 404 business error not tripping breaker, open breaker failing fast with `503 CATALOG_UNAVAILABLE` with zero stale fallback, half-open recovery, Prometheus metrics)

---

## 6. Verification Plan (Progressive Testing Policy)
1. Focused tests: `./mvnw -pl cart-service -am test -Dtest=CartResilienceIntegrationTest` and `./mvnw -pl order-service -am test -Dtest=OrderCatalogResilienceIntegrationTest -Dsurefire.failIfNoSpecifiedTests=false`
2. Checkpoint verification of affected modules: `./mvnw -pl cart-service,order-service -am verify`
