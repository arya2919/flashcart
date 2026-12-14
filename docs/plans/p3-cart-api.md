# Phase 3 — Cart Service REST API & Redis Implementation (`p3-cart-api`)

> **Status:** Completed — focused tests and affected-module verification (`./mvnw -pl cart-service -am verify`) pass.  
> **Depends On:** [p3-cart-design.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p3-cart-design.md) (Approved & Refined).  
> **Scope:** `cart-service` (port `8083`) using Spring Data Redis (Lettuce), JSON serialization (zero JDK serialization), atomic Lua scripts for cart mutations/limits/TTL/idempotency, 60s cache-aside product snapshots with single-flight coalescing, Prometheus metrics, and unit + Redis Testcontainers integration tests.

---

## Why This Implementation Structure

A high-traffic shopping cart backed by Redis must keep **write atomicity** inside Redis and **pricing authority** in `catalog-service`:

1. **Atomic Lua Scripts (`StringRedisTemplate` + Lettuce):** Bundling `HGET`/`HLEN`/`HSET`/`HDEL`, limit checks (`<= 50` distinct items, `1..99` quantity), 7-day sliding `EXPIRE`, and 24-hour `Idempotency-Key` SHA-256 fingerprint checks into server-side Lua scripts guarantees zero lost updates under 100-way concurrency, zero TTL leaks, and zero double-increments on retries.
2. **Pure JSON & String Serialization (Zero JDK Serialization):** All Redis keys, hash fields, and quantities use UTF-8 `StringRedisSerializer`. Cached `ProductSnapshot` values use Jackson JSON (`ObjectMapper` with `JavaTimeModule`), keeping Redis keys human-inspectable via `redis-cli` and immune to Java class-version fragility.
3. **Cache-Aside + Single-Flight Coalescing:** `GET /cart` performs one `HGETALL` and one batch `MGET` for `cart:product:{id}`, coalescing concurrent misses per `productId` behind a `CompletableFuture` so hot-SKU expirations never stampede `catalog-service`. Unknown or inactive products return **`422 Unprocessable Entity`** on writes (`POST`/`PUT`) and render gracefully as `available: false` on `GET /cart`.

---

## 1. Endpoints & Status Codes

All endpoints require `X-User-Id` (`1..64` chars, `^[a-zA-Z0-9_-]+$`; missing/invalid -> `400 Bad Request`).

| Endpoint | Headers | Request Body | Success | Key Error Codes |
| :--- | :--- | :--- | :--- | :--- |
| `GET /cart` | `X-User-Id` | *(none)* | `200 OK` (`CartResponse`) | `400 INVALID_USER_ID`, `503 CART_UNAVAILABLE` / `CATALOG_UNAVAILABLE` |
| `POST /cart/items` | `X-User-Id`, **`Idempotency-Key`** (required) | `{ "productId": "<uuid>", "quantity": 1..99 }` | `200 OK` (`CartResponse`, fresh or replayed) | `400 MISSING_IDEMPOTENCY_KEY` / `CART_LIMIT_EXCEEDED` / `QUANTITY_LIMIT_EXCEEDED`, `409 IDEMPOTENCY_CONFLICT`, **`422 PRODUCT_UNAVAILABLE`**, `503` |
| `PUT /cart/items/{productId}` | `X-User-Id` | `{ "quantity": 0..99 }` (`0` removes) | `200 OK` (`CartResponse`) | `400 CART_LIMIT_EXCEEDED` / `QUANTITY_LIMIT_EXCEEDED`, **`422 PRODUCT_UNAVAILABLE`**, `503` |
| `DELETE /cart/items/{productId}` | `X-User-Id` | *(none)* | `200 OK` (`CartResponse`) | `400 INVALID_USER_ID` / `INVALID_PARAMETER`, `503 CART_UNAVAILABLE` |
| `DELETE /cart` | `X-User-Id` | *(none)* | `204 No Content` | `400 INVALID_USER_ID`, `503 CART_UNAVAILABLE` |

> **Error Format:** RFC 7807 `ProblemDetail` (`errorCode`, `type`, `title`, `status`, `detail`, `instance`) consistent with `catalog-service` and `search-service`.

---

## 2. Atomic Redis Lua Scripts (`src/main/resources/redis/`)

1. **`cart_add_item.lua`** (`KEYS = [cart:{userId}, cart:idem:{userId}:{key}]`, `ARGV = [productId, delta, maxItems, maxQty, cartTtlSec, fingerprint, idemTtlSec]`):
   - Reads `GET KEYS[2]`:
     - If present: compares stored `fingerprint` against `ARGV[6]`:
       - Match -> returns `{"REPLAYED", storedQty}` (no cart mutation).
       - Mismatch -> returns `{"IDEMPOTENCY_CONFLICT", "0"}` (`409 Conflict`).
   - Checks `HGET KEYS[1] productId`:
     - If nil and `HLEN KEYS[1] >= maxItems` -> returns `{"MAX_ITEMS_EXCEEDED", "0"}` (`400`).
   - Computes `newQty = cur + delta`:
     - If `newQty > maxQty` -> returns `{"MAX_QUANTITY_EXCEEDED", tostring(cur)}` (`400`).
   - Executes `HSET KEYS[1] productId tostring(newQty)`, `EXPIRE KEYS[1] cartTtlSec`, and `SET KEYS[2] fingerprint.."|"..tostring(newQty) EX idemTtlSec`.
   - Returns `{"APPLIED", tostring(newQty)}`.
2. **`cart_set_item.lua`** (`KEYS = [cart:{userId}]`, `ARGV = [productId, qty, maxItems, maxQty, cartTtlSec]`):
   - If `qty == 0`: `HDEL KEYS[1] productId`; if `HLEN KEYS[1] > 0`, `EXPIRE KEYS[1] cartTtlSec`; returns `{"REMOVED", "0"}`.
   - If `qty > maxQty`: returns `{"MAX_QUANTITY_EXCEEDED", "0"}`.
   - If `HEXISTS KEYS[1] productId == 0` and `HLEN KEYS[1] >= maxItems`: returns `{"MAX_ITEMS_EXCEEDED", "0"}`.
   - Executes `HSET KEYS[1] productId tostring(qty)` + `EXPIRE KEYS[1] cartTtlSec`; returns `{"UPDATED", tostring(qty)}`.
3. **`cart_remove_item.lua`** (`KEYS = [cart:{userId}]`, `ARGV = [productId, cartTtlSec]`):
   - Executes `HDEL KEYS[1] productId`; if `HLEN KEYS[1] > 0`, `EXPIRE KEYS[1] cartTtlSec`; returns `{"REMOVED", "0"}`.

---

## 3. File List

### Modified Files
1. `cart-service/pom.xml` — add `spring-boot-starter-data-redis` (Lettuce), `spring-boot-starter-validation`, `spring-boot-testcontainers`, `testcontainers:junit-jupiter`, `testcontainers:testcontainers`.
2. `cart-service/src/main/resources/application.yml` — configure Redis (`127.0.0.1:${REDIS_PORT:6381}`, Lettuce timeouts), `flashcart.cart.*` (TTLs, limits, jitter, catalog base URL/timeouts), and `management.endpoint.health.show-details: always`.

### New Resources (`cart-service/src/main/resources/redis/`)
3. `redis/cart_add_item.lua` — atomic increment + limits + 7d TTL + 24h idempotency fingerprint script.
4. `redis/cart_set_item.lua` — atomic set/remove + limits + 7d TTL script.
5. `redis/cart_remove_item.lua` — atomic remove + conditional 7d TTL refresh script.

### New Main Source Files (`cart-service/src/main/java/com/flashcart/cart/...`)
6. `config/CartProperties.java` — `@ConfigurationProperties(prefix = "flashcart.cart")` Java `record`s (`ttlSeconds=604800`, `idempotencyTtlSeconds=86400`, `maxDistinctItems=50`, `maxQuantityPerItem=99`, `productCacheTtlSeconds=60`, `productCacheJitterSeconds=6`, `catalog.baseUrl`, `catalog.connectTimeoutMs=2000`, `catalog.readTimeoutMs=3000`).
7. `config/RedisConfig.java` — `StringRedisTemplate` (explicit `StringRedisSerializer`, zero JDK serialization) and pre-loaded `DefaultRedisScript<List>` beans for the 3 Lua scripts.
8. `api/dto/AddCartItemRequest.java`, `UpdateCartItemRequest.java`, `CartItemResponse.java`, `CartResponse.java` — Java `record` DTOs.
9. `api/error/CartException.java`, `CartExceptionHandler.java` — RFC 7807 `ProblemDetail` error mapping (`400`, `409`, `422`, `503`).
10. `api/controller/CartController.java` — `GET /cart`, `POST /cart/items`, `PUT /cart/items/{productId}`, `DELETE /cart/items/{productId}`, `DELETE /cart` (constructor injection only).
11. `catalog/CatalogProductSnapshot.java`, `CatalogClient.java`, `RestCatalogClient.java` — Spring `RestClient` calling `catalog-service` `GET /products/{id}` with connect/read timeouts (`200` -> snapshot, `404` -> empty, timeout/5xx -> `503 CATALOG_UNAVAILABLE`).
12. `catalog/CatalogProductCache.java` — 60s (+ jitter) Redis JSON cache-aside (`MGET` batch lookup, in-process single-flight `CompletableFuture` coalescing, graceful degradation on cache `SET` failure, hit/miss/not_found/error metrics).
13. `repository/RedisCartRepository.java` — executes the 3 atomic Lua scripts, `HGETALL`, and `DEL`, mapping `RedisConnectionFailureException`/`DataAccessException` to `503 CART_UNAVAILABLE`.
14. `service/CartService.java` — validates `X-User-Id`/`Idempotency-Key`, computes SHA-256 request fingerprint, validates product existence/activity (`422 PRODUCT_UNAVAILABLE` on write), orchestrates Redis mutations + enriched `CartResponse` with currency-grouped `subtotalsByCurrency`.
15. `metrics/CartMetrics.java` — `cart.catalog_cache.requests{outcome=hit|miss|not_found|error}`, `cart.catalog_cache.hit_ratio` gauge, and `cart.operations.duration{operation=...}` timer.

### New Test Files (`cart-service/src/test/java/com/flashcart/cart/...`)
16. `service/CartServiceTest.java` — unit tests for `X-User-Id` & `Idempotency-Key` validation, SHA-256 fingerprint determinism, currency-grouped subtotals, `422 PRODUCT_UNAVAILABLE`, `503 CART_UNAVAILABLE` / `CATALOG_UNAVAILABLE`, and cache hit-ratio calculation.
17. `CartApiIntegrationTest.java` — real `redis:7.4.2-alpine` Testcontainer + controllable `CatalogClient` stub covering:
    - Full CRUD (`GET`, `POST`, `PUT` set & `PUT qty=0` remove, `DELETE item`, `DELETE cart`)
    - 7-day sliding TTL refreshed on every write, not extended on `GET /cart`, and key deleted when last item removed
    - Limits: 50 distinct items max (`51st` -> `400 CART_LIMIT_EXCEEDED`), `1..99` quantity bounds, `422 PRODUCT_UNAVAILABLE` for unknown/inactive product on `POST`/`PUT`
    - **100 concurrent unique increments (`qty=1`, unique `Idempotency-Key`s) from an empty cart -> exactly `99` succeed (`200 OK`), `1` is rejected (`400 QUANTITY_LIMIT_EXCEEDED`), final Redis hash quantity == `99`**
    - Idempotent `POST` retry (same `Idempotency-Key` + same payload -> `200 OK` without double-incrementing) and payload conflict (same `Idempotency-Key` + different payload -> `409 Conflict`)
    - Cache-aside hit/miss + single-flight coalescing + JSON-only Redis storage check + `available: false` on `GET /cart` for deactivated product + `/actuator/health` (`redis: UP`) and `/actuator/prometheus` (`cart_catalog_cache_requests_total`, `cart_catalog_cache_hit_ratio`)
    - Infrastructure failures: `catalog-service` outage returns `503 CATALOG_UNAVAILABLE` on miss while warm cache hits still return `200 OK`; Redis outage returns `503 CART_UNAVAILABLE`

---

## 4. Verification Plan (Progressive Testing Policy)

1. **During implementation:** Compile `cart-service` and run focused unit + Redis Testcontainers tests (`./mvnw -pl cart-service -am test -Dtest=CartServiceTest,CartApiIntegrationTest -Dsurefire.failIfNoSpecifiedTests=false`).
2. **At checkpoint completion:** Run affected-module verification (`./mvnw -pl cart-service -am verify`).
3. **No `common` or parent `pom.xml` changes** are planned, so unrelated modules will not be rerun.
