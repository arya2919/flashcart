# Phase 3 — Product Cache Refinements & Hit-Ratio Verification (`p3-product-cache`)

> **Status:** Completed — focused WireMock/unit tests and affected-module verification (`./mvnw -pl cart-service -am verify`) pass.  
> **Depends On:** [p3-cart-design.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p3-cart-design.md) and [p3-cart-api.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p3-cart-api.md) (Completed).  
> **Scope:** Targeted refinements to `CatalogProductCache`, `CartMetrics`, and `CartService` (no rewrite of existing functionality), WireMock + Redis Testcontainers integration tests, and `docs/metrics.md`.

---

## Why Targeted Refinements Instead of a Rewrite

Prompt 3.2 already built and verified the core cache-aside layer (`CatalogProductCache`, `RestCatalogClient`, `CartMetrics`) with `MGET` batching, 60-second positive TTL + jitter, single-flight `CompletableFuture` coalescing, and Prometheus metrics. The only remaining gaps are **cache-penetration protection for repeated `404`s** (short 10-second negative caching on view reads without breaking authoritative mutation/checkout validation), **real HTTP WireMock integration tests** exercising `RestCatalogClient` end-to-end, and **centralized metrics documentation** (`docs/metrics.md`).

---

## 1. Existing Functionality (Already Implemented & Reused)

| Component | Existing Capability (Preserved) |
| :--- | :--- |
| [CatalogProductCache.java](file:///Users/arya/Desktop/FlashKart/cart-service/src/main/java/com/flashcart/cart/catalog/CatalogProductCache.java) | Batch `MGET` on `cart:product:{productId}`, Jackson JSON serialization, 60s TTL + configurable random jitter (`0..6s`), in-process single-flight `ConcurrentHashMap<UUID, CompletableFuture<...>>` with `finally` cleanup, graceful degradation on cache `SET` failure. |
| [RestCatalogClient.java](file:///Users/arya/Desktop/FlashKart/cart-service/src/main/java/com/flashcart/cart/catalog/RestCatalogClient.java) | Synchronous Spring `RestClient` calling `GET /products/{id}` with connect/read timeouts, mapping `404` -> `Optional.empty()` and `5xx`/network errors -> `503 CATALOG_UNAVAILABLE`. |
| [CartMetrics.java](file:///Users/arya/Desktop/FlashKart/cart-service/src/main/java/com/flashcart/cart/metrics/CartMetrics.java) | Low-cardinality `cart.catalog_cache.requests{outcome}` counter, `cart.catalog_cache.hit_ratio` gauge, and `cart.operations.duration{operation}` timer exposed at `/actuator/prometheus`. |
| [CartApiIntegrationTest.java](file:///Users/arya/Desktop/FlashKart/cart-service/src/test/java/com/flashcart/cart/CartApiIntegrationTest.java) | Already verifies CRUD, 7-day sliding TTL, limits, 100-concurrent-unique & 20-concurrent-identical idempotency tests, and basic cache/outage behavior. |

---

## 2. Missing Changes Only

### 2.1 Short Negative Caching (10s TTL) for Authoritative `404` Only
- **Configuration (`CartProperties` + `application.yml`):**
  - Add `productCacheNegativeTtlSeconds` (default `10L`, env `CART_PRODUCT_CACHE_NEGATIVE_TTL_SECONDS:10`).
- **Sentinel Value (`CatalogProductCache`):**
  - On an **authoritative `404` (`Optional.empty()`)** from `catalog-service`, store a distinct sentinel string (`"__NOT_FOUND__"`) at `cart:product:{productId}` with TTL = `productCacheNegativeTtlSeconds` (`10s`, no long positive TTL).
  - **Never** write a negative sentinel on infrastructure failures (`5xx`, timeout, `IOException` / `CATALOG_UNAVAILABLE`)—only authoritative `404` responses are negative-cached.
- **Authoritative Mutation & Checkout Boundary (No Stale Negative Bypass):**
  - **`GET /cart` (view-time `getProducts(ids)`):** Honors both positive 60s snapshots (`outcome="hit"`) and negative 10s sentinels (`outcome="negative_hit"`), protecting `catalog-service` from repeated `404` traffic for deactivated items sitting in carts.
  - **`POST /cart/items` & `PUT /cart/items/{productId}` (mutation validation `getProductForMutation(productId)`):**
    - Positive cached snapshot -> fast hit (preserves existing behavior).
    - Negative sentinel (`"__NOT_FOUND__"`) -> **bypasses the negative cache** and queries `catalog-service` authoritatively so a newly created or reactivated product is never falsely rejected with `422` for 10 seconds. If `catalog-service` now returns `200 ACTIVE`, the positive 60s snapshot immediately overwrites the negative sentinel.
  - **Phase 5 Checkout (`order-service`):** Calls `catalog-service` directly, bypassing `cart-service`'s Redis cache completely.

### 2.2 Hit/Miss Counter & Hit-Ratio Refinement (`CartMetrics`)
- Reuse existing metric names (`cart.catalog_cache.requests`, `cart.catalog_cache.hit_ratio`, `cart.operations.duration`).
- Add `outcome="negative_hit"` alongside existing `hit`, `miss`, `not_found`, and `error`:
  - **Hits saved from `catalog-service`:** `hit + negative_hit`
  - **Misses that called `catalog-service` (excluding outages):** `miss + not_found`
  - **Hit ratio:** `(hit + negative_hit) / (hit + negative_hit + miss + not_found)` (returns `0.0` when denominator is `0`; `error` excluded so outages do not distort cache efficiency).

### 2.3 WireMock Integration Test Suite (Real HTTP `RestCatalogClient` + Real Redis)
- Add `org.wiremock:wiremock-standalone:3.13.0` (`test` scope) to `cart-service/pom.xml`.
- Add `CatalogProductCacheWireMockIntegrationTest` using real `redis:7.4.2-alpine` Testcontainer + real `RestCatalogClient` talking to a local WireMock server (with `product-cache-negative-ttl-seconds=2` for fast expiry verification):
  1. **Cold miss -> subsequent hit:** First `GET /cart` triggers 1 HTTP `GET /products/{id}` to WireMock (`miss=1`), second `GET /cart` serves from Redis with 0 WireMock calls (`hit=1`, `hit_ratio=0.5`).
  2. **Negative caching & expiry (`404`):** `GET /cart` for a deactivated product gets `404` from WireMock -> caches `"__NOT_FOUND__"` with short TTL -> immediate second `GET /cart` returns `available: false` with 0 additional WireMock calls (`negative_hit=1`) -> after TTL expires, third `GET /cart` hits WireMock again.
  3. **Authoritative mutation bypasses negative cache:** After a `404` is negative-cached, WireMock is updated to `200 OK` (`ACTIVE`), and `POST /cart/items` immediately succeeds (`200 OK`) and replaces the sentinel with the positive snapshot.
  4. **Infrastructure failure (`500` / fault) never negative-cached:** WireMock returns `500` -> `GET /cart` returns `503 CATALOG_UNAVAILABLE`, Redis has **no** sentinel key, and once WireMock returns `200`, the next `GET /cart` succeeds immediately.
  5. **Concurrent cold misses -> single HTTP call:** 10 concurrent threads request the same cold `productId` (WireMock delayed 100ms) -> WireMock verifies **exact `1`** HTTP `GET /products/{id}` request received.

### 2.4 Metrics Documentation (`docs/metrics.md`)
- Create `docs/metrics.md` documenting actual Prometheus metric names exposed across `catalog-service`, `search-service`, and `cart-service`, with copy-pasteable PromQL queries for `cart-service`'s 5-minute windowed cache hit ratio, latency percentiles, and error rates.

---

## 3. File List

### Modified Files (5)
1. `cart-service/pom.xml` — add `org.wiremock:wiremock-standalone:3.13.0` (`test` scope).
2. `cart-service/src/main/resources/application.yml` — add `flashcart.cart.product-cache-negative-ttl-seconds: ${CART_PRODUCT_CACHE_NEGATIVE_TTL_SECONDS:10}`.
3. `cart-service/src/main/java/com/flashcart/cart/config/CartProperties.java` — add `productCacheNegativeTtlSeconds` (default `10L`).
4. `cart-service/src/main/java/com/flashcart/cart/metrics/CartMetrics.java` — count `negative_hit` in hits and `not_found` in misses for `computeHitRatio()`, preserving existing metric names.
5. `cart-service/src/main/java/com/flashcart/cart/catalog/CatalogProductCache.java` + `service/CartService.java` — add 10s negative sentinel caching on authoritative `404` only, `negative_hit` metric on `GET /cart`, and `getProductForMutation(productId)` bypassing negative sentinels on `POST`/`PUT`.

### New Files (2)
6. `cart-service/src/test/java/com/flashcart/cart/CatalogProductCacheWireMockIntegrationTest.java` — real WireMock + Redis Testcontainers suite covering cold miss, hit, negative-cache expiry, mutation bypass, `500` failure handling (never cached), and 10-way concurrent single-flight coalescing.
7. `docs/metrics.md` — Prometheus metric catalog & PromQL reference (including windowed cache hit ratio).

*(Plus minor unit-test update in `CartServiceTest.java` for the new `CartProperties` field and negative-cache hit-ratio math.)*

---

## 4. Verification Plan (Progressive Testing Policy)

1. **During implementation:** Run focused cache & unit tests (`./mvnw -pl cart-service -am test -Dtest=CartServiceTest,CatalogProductCacheWireMockIntegrationTest -Dsurefire.failIfNoSpecifiedTests=false`).
2. **At checkpoint completion:** Run affected-module verification (`./mvnw -pl cart-service -am verify`).
3. **Unrelated modules** will not be rerun (`common` and parent `pom.xml` remain unchanged).

---

## 5. Phase 3 Closure Summary — Actual Results & Known Limitations

### 5.1 Actual Test & Concurrency Results (Reused from Passing `cart-service` Verification)

- **Focused WireMock & Unit Tests:** `./mvnw -pl cart-service -am test -Dtest=CartServiceTest,CatalogProductCacheWireMockIntegrationTest -Dsurefire.failIfNoSpecifiedTests=false` -> **`BUILD SUCCESS` (14.4s, 9/9 passed)**.
- **Affected-Module Verification:** `./mvnw -pl cart-service -am verify` -> **`BUILD SUCCESS` (18.5s, 15/15 passed)**:
  - `CartApiIntegrationTest` (`redis:7.4.2-alpine`): 5/5 passed — CRUD + UTF-8/JSON Redis storage, 7-day sliding TTL on writes only, 50-item / 99-qty limits & `422`, **100 concurrent unique increments -> exact `99` successes + `1` `QUANTITY_LIMIT_EXCEEDED`**, **20 concurrent identical-key requests -> `20` HTTP `200` with final quantity `2`**, `409` payload conflict, idempotency replay preceding catalog validation.
  - `CatalogProductCacheWireMockIntegrationTest` (`redis:7.4.2-alpine` + WireMock): 4/4 passed — cold miss -> subsequent hit, 10s negative-cache (`__NOT_FOUND__`) hit & expiry, `POST /cart/items` bypassing negative sentinel and replacing it with positive JSON, `500` error never negative-cached (`503`), and **10-way concurrent misses -> exact `1` HTTP call** for both existing and `404` products.
  - `CartServiceTest`: 5/5 passed (including mutually exclusive hit-ratio verification `(hit + negative_hit) / (hit + negative_hit + miss + not_found)` with `error` excluded).
  - `CartServiceApplicationTests`: 1/1 passed.
- **Full-Reactor Verification:** Deferred to the next cross-service integration milestone (`common` and parent `pom.xml` were not modified in Phase 3).

### 5.2 Audited Invariants & Known Limitations

- **Coalesced Metric Semantics:** Single-flight followers attach to the leader's `CompletableFuture` without recording duplicate `miss`/`not_found`/`error` counts; counters therefore reflect Redis hits plus deduplicated origin HTTP calls.
- **Authoritative Mutation & Replay Ordering:** `POST /cart/items` checks `cart:idem:{userId}:{key}` before catalog validation (and rechecks atomically inside `cart_add_item.lua`). Mutations (`POST`/`PUT` with `qty > 0`) call `getProductForMutation(productId)` so negative sentinels never cause false `422`s; `PUT` with `qty = 0` skips catalog validation so unavailable items can always be removed.
- **Known Limitations:** Local Compose Redis runs volatile (`--save "" --appendonly no`, `256m` memory limit); positive cache entries have up to `60s` (+ `6s` jitter) advisory staleness on `GET /cart` (Phase 5 checkout re-validates prices directly against `catalog-service`); single-flight coalescing is in-process per JVM instance.
