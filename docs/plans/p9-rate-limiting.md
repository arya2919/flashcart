# Phase 9 — Redis Token-Bucket Rate Limiting Plan (`p9-rate-limiting`)

> **Status:** Completed — Redis token-bucket rate limiting, spoofing-proof key resolution, per-route read/write policies, `429` + `Retry-After` `ProblemDetail`, Redis outage fail-closed/fail-open handling, and Testcontainers tests verified.  
> **Depends On:** Completed [p9-gateway.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p9-gateway.md) (`api-gateway` on port `8080`).  
> **Goal:** Implement non-blocking, Redis-backed token-bucket rate limiting in `api-gateway` using Spring Cloud Gateway's `RequestRateLimiter` / `RedisRateLimiter`, with spoofing-proof key resolution, RFC 7807 `429 Too Many Requests` + `Retry-After` responses, explicit Redis-outage policies (fail-closed for `POST /api/orders`, fail-open for reads), and Prometheus metrics.

---

## 1. Algorithm Comparison & Selection

| Algorithm | How It Works | Burst Behavior | Boundary Spike Risk | Redis Cost | Fit for FlashCart |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Fixed Window Counter** | Increment `key:{window}` with `TTL = window`. | Allows up to `2x` limit across window boundary (`t=0.99s` + `t=1.01s`). | **High** (2x spike at window edges). | 1 key, `INCR` + `EXPIRE`. | Too coarse for protecting `POST /api/orders` against flash-sale spikes. |
| **Sliding Window Log / Counter** | Tracks exact timestamps (`ZSET`) or weighted overlap of two windows. | Strictly smooth; no burst allowance. | Low / None. | Higher memory (`ZSET` per request) or approximate counters. | Rejects legitimate short UI bursts (e.g., page load fetching catalog + categories + cart). |
| **Token Bucket (**Selected: `RedisRateLimiter`**)** | Bucket holds up to `burstCapacity` tokens, refilling continuously at `replenishRate` tokens/sec via an atomic Redis Lua script. | Allows controlled short bursts (`burstCapacity`), then enforces steady-state rate (`replenishRate`). | **None** (continuous refill). | 2 small keys per identity (`tokens`, `timestamp`), 1 atomic `EVALSHA`. | **Best fit:** First-class reactive Spring Cloud Gateway support, atomic across gateway replicas, supports controlled UI bursts while strictly capping sustained checkout rate. |

---

## 2. Rate-Limit Policy by Route & Method

All limits are configurable under `flashcart.gateway.rate-limit.*`:

| Route ID | Method(s) & Path | Replenish Rate | Burst Capacity | Redis-Outage Policy | Rationale |
| :--- | :--- | :---: | :---: | :--- | :--- |
| `catalog-products-read` | `GET /api/catalog/products/**` | `20` req/s | `40` | **Fail-Open** | High-traffic storefront browsing; preserve read availability on brief Redis blip. |
| `catalog-categories-read` | `GET /api/catalog/categories/**` | `20` req/s | `40` | **Fail-Open** | Storefront navigation reads. |
| `search-read` | `GET /api/search/**` | `20` req/s | `40` | **Fail-Open** | Typeahead/faceted search reads. |
| `cart-read` | `GET /api/cart` | `20` req/s | `40` | **Fail-Open** | Cart view reads. |
| `orders-read` | `GET /api/orders`, `GET /api/orders/**` | `20` req/s | `40` | **Fail-Open** | Order status polling (`202` -> `CONFIRMED`). |
| `orders-create` | `POST /api/orders` | **`2` req/s** | **`5`** | **Fail-Closed (`503`)** | Triggers multi-service Checkout Saga (Inventory + Payment); must never run unprotected during Redis outage. |
| `cart-write` | `POST`, `PUT`, `DELETE /api/cart/**` | `10` req/s | `20` | **Fail-Open** | Interactive add/update/remove cart mutations. |
| `catalog-write` | `POST`, `PUT`, `PATCH`, `DELETE /api/catalog/**` | `5` req/s | `10` | **Fail-Closed (`503`)** | Low-frequency catalog mutations writing PostgreSQL + outbox. |

---

## 3. Spoofing-Proof Key Resolution (`TrustedRateLimitKeyResolver`)

1. **Verified User Identity:**
   - Uses verified principal/user attribute when present, or `X-User-Id` **only** when `flashcart.gateway.identity.allow-unverified-user-header=true` (local development profile only; `EdgeAccessControlFilter` strips untrusted `X-User-Id` in default/production mode).
   - Key format: `user:<userId>`.
2. **Trusted Client IP Fallback:**
   - Uses actual TCP peer address (`exchange.getRequest().getRemoteAddress()`).
   - **Never trusts client-supplied `X-Forwarded-For`** unless the direct peer IP is explicitly listed in `flashcart.gateway.rate-limit.trusted-proxies` (default empty).
   - Key format: `ip:<peerIp>`.
3. **Anti-Spoofing Guarantee:** Rotating fake `X-Forwarded-For` or fake `X-User-Id` headers against the default gateway profile always resolves to the same `ip:<peerIp>` bucket.

---

## 4. `429` ProblemDetail, `Retry-After`, Redis Outage Handling & Metrics

- **Custom Reactive `RateLimitingGatewayFilterFactory` (wrapping Spring Cloud Gateway's `RedisRateLimiter`):**
  - Calls `RedisRateLimiter.isAllowed(routeId, key)` with a bounded reactive `.timeout(Duration.ofMillis(redisTimeoutMs))` (default `250ms`) so a hung Redis socket never blocks Netty threads.
  - **When rate-limited (`!response.isAllowed()`):**
    - Increments **`gateway_rate_limited_total{route}`**.
    - Sets `Retry-After` header (`Math.max(1, (int) Math.ceil(1.0 / replenishRate))`), `X-Request-Id`, and standard `X-RateLimit-*` headers.
    - Returns **`429 Too Many Requests`** with `application/problem+json` RFC 7807 `ProblemDetail` (`errorCode=RATE_LIMITED`, `route`, `retryAfterSeconds`, `requestId`, `timestamp`).
  - **When Redis fails or times out (`onErrorResume`):**
    - Increments **`gateway_rate_limiter_errors_total{route, action}`** (`action = fail_closed | fail_open`).
    - If route is **fail-closed** (`orders-create`, `catalog-write`): returns **`503 Service Unavailable`** with `application/problem+json` `ProblemDetail` (`errorCode=RATE_LIMITER_UNAVAILABLE`, `requestId`, `timestamp`).
    - If route is **fail-open** (reads, `cart-write`): logs warning and forwards request to downstream service.

---

## 5. File List

### Modified Files (5)
1. `api-gateway/pom.xml` — add `spring-boot-starter-data-redis-reactive`, plus test dependencies `spring-boot-testcontainers`, `testcontainers:junit-jupiter`.
2. `api-gateway/src/main/resources/application.yml` — add `spring.data.redis` (`127.0.0.1:${REDIS_PORT:6381}`) and `flashcart.gateway.rate-limit.*` defaults.
3. `api-gateway/src/main/java/com/flashcart/gateway/config/GatewayProperties.java` — add `RateLimit` nested record (`enabled`, `redisTimeoutMs`, `trustedProxies`, per-tier `read`, `orderCreate`, `cartWrite`, `catalogWrite`).
4. `api-gateway/src/main/java/com/flashcart/gateway/metrics/GatewayMetrics.java` — add `recordRateLimited(route)` (`gateway.rate.limited`) and `recordRateLimiterError(route, action)` (`gateway.rate.limiter.errors`).
5. `api-gateway/src/main/java/com/flashcart/gateway/config/GatewayRoutesConfig.java` — split routes by read/write HTTP methods and attach `RateLimitingGatewayFilterFactory` with each tier's policy.

### New Files (5)
6. `api-gateway/src/main/java/com/flashcart/gateway/ratelimit/TrustedRateLimitKeyResolver.java` — spoofing-proof `KeyResolver`.
7. `api-gateway/src/main/java/com/flashcart/gateway/ratelimit/RateLimitingGatewayFilterFactory.java` — non-blocking `RedisRateLimiter` wrapper emitting `429` `ProblemDetail` + `Retry-After`, Redis outage fail-closed/fail-open handling, and metrics.
8. `api-gateway/src/test/java/com/flashcart/gateway/RateLimitingIntegrationTest.java` — Redis Testcontainer (`redis:7.4-alpine`) + WireMock covering: `POST /api/orders` burst (5 ok, 6th `429` + `Retry-After` + `ProblemDetail`), `GET /api/catalog/products` burst (40 ok, 41st `429`), token replenishment over time, spoofing prevention (rotating `X-Forwarded-For` & `X-User-Id`), independent user buckets, and Redis outage (fail-closed `503` on `POST /api/orders`, fail-open `200` on `GET /api/catalog/products`, metrics verified).
9. `docs/metrics.md` — add `gateway_rate_limited_total` and `gateway_rate_limiter_errors_total` + PromQL.
10. `docs/plans/p9-rate-limiting.md` — mark `Completed` upon verification.

---

## 6. Verification Plan (Progressive Testing Policy)
1. Focused rate-limit tests: `./mvnw -pl api-gateway -am test -Dtest=RateLimitingIntegrationTest`
2. Full `api-gateway` module verification (preserving all existing Prompt 9.1 tests): `./mvnw -pl api-gateway -am verify`
