# Phase 3 — Shopping Cart Service & Redis Design (`p3-cart-design`)

> **Status:** Approved (Refined for Prompt 3.2) — ready for implementation.  
> **Approved Decisions:** Redis `HASH` per cart (`cart:{userId}`), `X-User-Id` identity header, mandatory `Idempotency-Key` on `POST /cart/items` only (naturally idempotent `PUT`/`DELETE` do not require it).  
> **Scope:** Design only (`cart-service` on port `8083`, Redis `7.4.2-alpine` on `127.0.0.1:6381`, synchronous REST reads to `catalog-service` on port `8081`).  
> **Source of Truth:** `catalog-service` (PostgreSQL `catalog_db`) remains the sole source of truth for product metadata, pricing, and availability. `cart-service` owns ephemeral user cart state `(productId -> quantity)` in Redis and maintains a short-lived cache-aside product snapshot cache.

---

## Why Redis Instead of PostgreSQL for Shopping Carts

Shopping cart traffic has a completely different access profile from catalog or order transactions:

- **High write/read frequency, simple key-value access:** Every storefront header render, add-to-cart click, and quantity stepper hits `cart-service`, always keyed by a single `userId` with no relational joins.
- **Short-lived, ephemeral lifecycle:** Abandoned carts should disappear automatically without scheduled `DELETE FROM cart WHERE updated_at < ...` table-bloat jobs or PostgreSQL vacuum pressure.
- **Sub-millisecond latency & native TTLs:** Redis (`redis:7.4.2-alpine`) serves `O(1)` hash mutations and enforces automatic expiration (`EXPIRE`) natively in memory.

> **Redis Persistence & Eviction Limitations:** Local Docker Compose (`infra/docker-compose.yml`) runs `redis:7.4.2-alpine` as a single node with `--save "" --appendonly no` and `mem_limit: 256m`. Restarting the Redis container **wipes all active carts, product caches, and 24-hour `Idempotency-Key` records**. Furthermore, if Redis reaches memory limits under a `volatile-*` eviction policy, keys with TTLs may be evicted early (before 7 days / 24 hours). Because carts are pre-checkout convenience state—not a financial ledger—this is acceptable for local development. Production deployments should enable AOF persistence (`appendonly yes`), replication/failover (Sentinel or Cluster), and eviction monitoring (`evicted_keys`), while keeping PostgreSQL (`order_db`) as the financial system of record.

```mermaid
flowchart LR
    Client["Storefront / API Gateway"]
    Cart["cart-service (8083)"]
    Redis["Redis 7.4.2 (6381)"]
    Catalog["catalog-service (8081)"]
    Prom["Prometheus (/actuator/prometheus)"]

    Client -->|"GET/POST/PUT/DELETE /cart..."| Cart
    Cart -->|"Lua: HSET/HINCRBY/HDEL + EXPIRE 7d"| Redis
    Cart -->|"MGET cart:product:{id} (60s cache-aside)"| Redis
    Cart -->|"On cache miss: GET /products/{id}"| Catalog
    Cart -->|"Expose cache hit/miss metrics"| Prom
```

---

## 1. Decision 1 — Redis Data Structure: `HASH` vs. JSON `STRING`

### Decision
Use **one Redis `HASH` per user cart**, where:
- **Key:** `cart:{userId}`
- **Field:** `<productId>` (canonical UUID string)
- **Value:** `<quantity>` (positive integer string, e.g., `"2"`)

### Trade-Off Comparison

| Dimension | `HASH` per Cart (`field=productId, value=quantity`) — **Chosen** | Single JSON `STRING` per Cart |
| :--- | :--- | :--- |
| **Single-Item Updates** | `O(1)` field mutation (`HSET`, `HINCRBY`, `HDEL`) without fetching or rewriting other cart items. | Must read full cart (`GET`), deserialize JSON, mutate, re-serialize, and `SET` entire payload. |
| **Concurrent Writes (e.g., two tabs)** | **Race-free:** Updating Product A and incrementing Product B concurrently never overwrite each other; Lua script executes atomically on one thread. | **Lost-update risk:** Two concurrent read-modify-write cycles clobber each other unless wrapped in `WATCH`/`MULTI`/`EXEC` optimistic retry loops. |
| **Memory & CPU** | Redis stores small hashes (`<= 512` fields) in compact **`listpack`** encoding; zero JSON parsing on writes. | Higher CPU/memory from repeated JSON serialization/deserialization on every mutation. |
| **Per-Item Extensibility** | Best when each line item is `(productId, quantity)`. Adding rich per-item attributes later (e.g., gift message, variant notes) would require JSON values inside hash fields or a separate structure. | Naturally holds arbitrary nested per-item metadata in one document. |

### Why `HASH` Wins for FlashCart
A FlashCart cart item is strictly `(productId, quantity)`—product name, SKU, currency, and price live in `catalog-service`, not in the cart. Using a Redis `HASH` eliminates lost-update concurrency bugs, avoids serialization overhead on writes, and keeps memory usage minimal.

### Cart Limits & Validation Rules

| Limit / Rule | Value | Violation Behavior |
| :--- | :--- | :--- |
| **Max distinct items per cart** | `50` | `400 Bad Request` (`CART_LIMIT_EXCEEDED`) — bounds hash size and `MGET`/catalog fan-out |
| **Quantity per item (`POST`)** | `1..99` (resulting total `<= 99`) | `400 Bad Request` (`QUANTITY_LIMIT_EXCEEDED` / `INVALID_PARAMETER`) |
| **Quantity per item (`PUT`)** | `0..99` (`0` removes item via `HDEL`) | `400 Bad Request` (`QUANTITY_LIMIT_EXCEEDED` / `INVALID_PARAMETER`) |
| **`X-User-Id` format** | Non-blank, `1..64` chars, `^[a-zA-Z0-9_-]+$` | `400 Bad Request` (`INVALID_USER_ID`) — prevents Redis key/glob injection |
| **`Idempotency-Key` (`POST` only)** | Required, non-blank, `1..128` chars | `400 Bad Request` (`MISSING_IDEMPOTENCY_KEY` / `INVALID_IDEMPOTENCY_KEY`) |
| **Empty cart cleanup** | `HLEN == 0` after `HDEL` | Redis deletes `cart:{userId}` automatically |

---

## 2. Decision 2 — Key Naming Convention

All `cart-service` keys use colon-delimited namespaces prefixed with `cart:` to ensure clean service-level keyspace isolation (even when sharing a single local Redis instance) and easy prefix inspection:

| Key Pattern | Redis Type | TTL | Purpose |
| :--- | :--- | :--- | :--- |
| `cart:{userId}` | `HASH` | `7 days` (`604,800s`, sliding on write) | Active shopping cart (`field = productId`, `value = quantity`). Using `{userId}` also aligns with Redis Cluster hash-slot routing if scaled later. |
| `cart:product:{productId}` | `STRING` (JSON) | `60 seconds` (fixed) | Short-lived cache-aside snapshot of `catalog-service`'s `ProductResponse` (`id`, `sku`, `name`, `priceCents`, `currency`, `categoryId`, `status`, `version`). |
| `cart:idem:{userId}:{idempotencyKey}` | `STRING` (JSON) | `24 hours` (`86,400s`) | Idempotency record for non-idempotent `POST /cart/items` (increment quantity) retries, honoring `AGENTS.md`. |

- **Key Safety Validation:** `userId` is validated (non-blank, max 64 chars, `^[a-zA-Z0-9_-]+$`) so untrusted input can never inject Redis delimiter characters (`:`, `*`, `?`, whitespace).

---

## 3. Decision 3 — 7-Day Sliding TTL Refreshed on Every Write

### Policy
- Every cart mutation (`POST /cart/items`, `PUT /cart/items/{productId}`, `DELETE /cart/items/{productId}` when items remain) resets the key's TTL to **`7 days` (`604,800 seconds`)**.
- Pure reads (`GET /cart`) do **not** extend TTL, keeping reads side-effect-free and preventing passive background/bot reads from keeping abandoned carts alive forever.
- `DELETE /cart` executes `DEL cart:{userId}` immediately.

### Atomic Cart Mutation + TTL Refresh + Idempotency (Single Lua Script)

Executing `HINCRBY`, `EXPIRE`, and `SET cart:idem:...` as separate Redis commands creates two failure windows:
- Crashing between `HINCRBY` and `EXPIRE` leaves a key with `TTL = -1` (unbounded memory leak).
- Crashing between `HINCRBY` and `SET cart:idem:...` causes a client retry with the same `Idempotency-Key` to **double-increment** the cart!

To eliminate both windows, every cart write executes as a **single atomic Redis Lua script**:

1. **`POST /cart/items` (Atomic Increment + 7-Day TTL + 24-Hour Idempotency Record):**
   - **Keys:** `KEYS[1] = cart:{userId}`, `KEYS[2] = cart:idem:{userId}:{idempotencyKey}` (both share the `{userId}` hash tag so they map to the same Redis Cluster slot).
   - **Request Fingerprint:** `cart-service` computes a deterministic SHA-256 fingerprint of the canonical request payload (`productId + ":" + quantity`) before invoking the Lua script.
   - **Atomic Lua Steps:**
     1. Read `KEYS[2]` (`cart:idem:{userId}:{idempotencyKey}`).
     2. **If record exists:** compare stored `fingerprint` with incoming `fingerprint`:
        - **Match (Replay):** Do **not** mutate `cart:{userId}`. Return `REPLAYED` + stored resulting quantity (`cart-service` returns `200 OK` with the replayed state, guaranteeing retries never double-add).
        - **Mismatch (Conflict):** Return `IDEMPOTENCY_CONFLICT` (`cart-service` returns **`409 Conflict`**, `IDEMPOTENCY_KEY_REUSED_WITH_DIFFERENT_PAYLOAD`).
     3. **If record does not exist (Fresh Request):**
        - Check `maxDistinctItems` (`50`) if `productId` is not already in `KEYS[1]`.
        - Compute `newQty = currentQty + delta`; verify `newQty <= 99`.
        - Execute `HSET KEYS[1] productId newQty` and `EXPIRE KEYS[1] 604800` (7-day sliding TTL).
        - Execute `SET KEYS[2] <fingerprint>|<newQty> EX 86400` (24-hour idempotency TTL).
        - Return `APPLIED` + `newQty` (`cart-service` returns `200 OK` / `201 Created`).
2. **`PUT /cart/items/{productId}` (Atomic Set Quantity + 7-Day TTL):**
   - If `qty == 0`: executes `HDEL`; if `HLEN > 0`, refreshes `EXPIRE 604800`.
   - If `qty > 0`: checks `maxDistinctItems` (for new field) and `maxQuantity (99)`, executes `HSET` + `EXPIRE 604800` atomically.
3. **`DELETE /cart/items/{productId}` (Atomic Remove + 7-Day TTL):**
   - Executes `HDEL`; if `HLEN > 0`, refreshes `EXPIRE 604800`.

---

## 4. Decision 4 — Pricing, 60s Cache-Aside, Stale-Price Risk & Checkout Re-Validation

### 4.1 Why the Cart Stores `(productId, quantity)` Only
`catalog-service` (PostgreSQL `catalog_db`) is the **single source of truth** for prices, names, currencies, and `ACTIVE`/`INACTIVE` status. Storing `priceCents` inside `cart:{userId}` would copy mutable pricing data into thousands of user carts—a price update in `catalog-service` would leave carts showing outdated prices for up to 7 days.

### 4.2 View-Time Price Resolution with 60-Second Cache-Aside

```mermaid
sequenceDiagram
    participant Client
    participant Cart as cart-service (8083)
    participant Redis as Redis (6381)
    participant Catalog as catalog-service (8081)

    Client->>Cart: GET /cart (X-User-Id: user-123)
    Cart->>Redis: HGETALL cart:user-123
    Redis-->>Cart: { P1: 2, P2: 1 }
    Cart->>Redis: MGET cart:product:P1 cart:product:P2
    Redis-->>Cart: [ JSON(P1) (HIT), nil (MISS) ]
    Note over Cart: Record hit metric for P1, miss metric for P2
    Cart->>Catalog: GET /products/P2
    alt 200 OK (ACTIVE)
        Catalog-->>Cart: ProductResponse(P2)
        Cart->>Redis: SET cart:product:P2 JSON(P2) EX 60
    else 404 Not Found (INACTIVE / deleted)
        Catalog-->>Cart: 404
        Note over Cart: Mark P2 available=false in cart response (do not fail entire cart)
    end
    Cart-->>Client: 200 OK (enriched items, lineTotals, subtotalsByCurrency)
```

**Key implementation details:**
- **Batch Cache Lookup (`MGET`):** Fetching all `cart:product:{productId}` keys in a single `MGET` avoids N+1 Redis round-trips when rendering a multi-item cart.
- **Unavailable / Deactivated Products (`404`):** `catalog-service`'s `GET /products/{id}` returns `404` for `INACTIVE` or nonexistent products. When a product in a user's cart becomes `INACTIVE`, `GET /cart` does **not** fail the whole request—it returns that item with `available: false` (and `unitPriceCents: null`, excluded from payable subtotals) so the shopper can see and remove it. We do **not** cache `404` responses by default (so reactivated/newly created products appear immediately; short negative caching is noted as an optional hardening lever against cache penetration).
- **Currency-Safe Subtotals:** Following FlashCart's currency rule from Phase 2, `lineTotalCents = unitPriceCents * quantity` (integer minor units), and cart subtotals are grouped by ISO-4217 currency (`Map<String, Long> subtotalsByCurrency`) so mixed currencies are never summed together.
- **Cache Stampede (Thundering Herd) Protection:**
  - **In-process single-flight coalescing:** `CatalogProductCache` maintains a `ConcurrentHashMap<UUID, CompletableFuture<Optional<CachedProductSnapshot>>>` of in-flight catalog lookups. When a popular product's 60-second cache entry expires under concurrent load, only **one** thread calls `catalog-service` `GET /products/{id}` while concurrent callers wait on the same `CompletableFuture` (which is always removed in `finally`).
  - **TTL jitter:** Populated cache entries use `60s + random(0..maxJitterSeconds)` (default jitter `0..6s`, configurable to `0s` in deterministic tests) so products loaded together do not expire in a synchronized wave.
- **Validation on Write (`POST /cart/items` / `PUT /cart/items/{productId}`):** Before adding/updating a product (`qty > 0`), `cart-service` verifies the product exists and is `ACTIVE` (via the same 60s cache-aside lookup), rejecting unknown/inactive products with `404 Not Found`.

### 4.3 Headline Metric — Cache Hit Ratio

The cache hit ratio is the primary performance metric for Phase 3:

- **Micrometer Metrics (exposed at `/actuator/prometheus`, low-cardinality tags only):**
  - `cart.catalog_cache.requests` (Counter, tag: `outcome` = `hit` | `miss` | `not_found` | `error`):
    - `hit`: product snapshot served directly from Redis `cart:product:{productId}`.
    - `miss`: absent in Redis, fetched from `catalog-service` (`200 OK`), and cached for 60s (+ jitter).
    - `not_found`: absent in Redis and `catalog-service` returned `404` (tracked separately from `hit`/`miss`).
    - `error`: `catalog-service` transport error / timeout / `5xx` (tracked separately so outages do not distort cache efficiency).
  - `cart.catalog_cache.hit_ratio` (Gauge): process-lifetime cumulative ratio `hits / (hits + misses)` in `[0.0, 1.0]` (`0.0` before the first hit/miss)—convenient for local smoke checks and tests.
  - `cart.operations.duration` (Timer, tag: `operation` = `get_cart` | `add_item` | `update_item` | `remove_item` | `clear_cart`).
- **Windowed Production PromQL (Recommended for Dashboards & Alerts):**
  Because a cumulative JVM gauge dilutes recent cache regressions over long uptimes, dashboards and alerts compute the **5-minute windowed hit ratio** from the counters:
  ```promql
  sum(rate(cart_catalog_cache_requests_total{outcome="hit"}[5m]))
  /
  sum(rate(cart_catalog_cache_requests_total{outcome=~"hit|miss"}[5m]))
  ```
- Under typical storefront traffic (repeated cart views and popular products), a 60s TTL yields **80–95%+ cache hit ratio**, shielding `catalog-service` and PostgreSQL from read amplification.

### 4.4 Stale-Price Risk & Mitigation

- **The Risk:** Because `cart:product:{productId}` uses a **60-second TTL**, a product's price change or deactivation in `catalog-service` can take up to **60 seconds** to reflect in `GET /cart`.
- **Why 60 Seconds Is Acceptable for Cart Viewing:**
  - Viewing a cart is advisory, not a binding financial commitment.
  - A 60-second window keeps displayed prices fresh enough for shoppers while absorbing flash-sale read spikes on hot SKUs without hammering PostgreSQL.
  - *Future Enhancement (Optional):* `cart-service` can subscribe to `catalog.product.v1` Kafka events to issue `DEL cart:product:{productId}` on `ProductUpdated`/`ProductDeactivated`—shrinking staleness from 60s to ~1s while keeping the 60s TTL as a safety net.

### 4.5 How Checkout (`order-service`, Phase 5) Will Re-Validate Prices

**Golden Rule:** Checkout **never** trusts client-submitted prices or `cart-service`'s 60-second cached prices.

When a user initiates checkout (`POST /orders` in Phase 5):
1. `order-service` reads the user's `(productId, quantity)` pairs from `cart-service`.
2. `order-service` calls `catalog-service` **directly** (bypassing `cart-service`'s Redis cache) to fetch the **authoritative** `priceCents`, `currency`, and `status` from PostgreSQL `catalog_db`.
3. `order-service` verifies every product is still `ACTIVE`. If any product became `INACTIVE` or its authoritative price differs from the price the user saw at checkout initiation (e.g., `expectedTotalCents` / per-item `expectedPriceCents`), `order-service` rejects checkout with **`409 Conflict`** (`PRICE_CHANGED` or `PRODUCT_UNAVAILABLE`), returning the updated authoritative prices so the user explicitly confirms before payment.
4. Once validated, `order-service` writes the immutable authoritative `unitPriceCents`, `currency`, and `productName` onto `order_item` rows in `order_db` before reserving inventory and authorizing payment.

---

## 5. REST API Surface, Idempotency & Failure Modes

### Endpoints (Scoped by `X-User-Id` Header)

| Method & Path | Idempotency | Behavior |
| :--- | :--- | :--- |
| `GET /cart` | Naturally idempotent (read) | Reads `HGETALL cart:{userId}`, enriches via 60s cache-aside, returns items + `subtotalsByCurrency` + `itemCount`. |
| `POST /cart/items` | **Requires `Idempotency-Key` header** (`cart:idem:{userId}:{key}`, 24h TTL) | Adds/increments `quantity` for `productId` (validates product exists & is `ACTIVE`, enforces max items/qty, refreshes 7d TTL atomically). |
| `PUT /cart/items/{productId}` | Naturally idempotent (absolute set) | Sets exact `quantity` (`0` removes item; `1..99` validates product & refreshes 7d TTL atomically). |
| `DELETE /cart/items/{productId}` | Naturally idempotent | Removes `productId` from cart (`HDEL`); refreshes 7d TTL if remaining items exist. |
| `DELETE /cart` | Naturally idempotent | Deletes `cart:{userId}` (`204 No Content`). |

### Trusted Identity Propagation Through the Future API Gateway

- **Trust Boundary:** `cart-service` trusts the `X-User-Id` header **only** as an internal service behind `api-gateway` (port `8080`). It must never be exposed directly to untrusted public clients in production.
- **API Gateway Responsibility (Future Phase):**
  1. **Strip Untrusted Headers:** At the ingress edge, `api-gateway` unconditionally strips any client-supplied `X-User-Id` header to prevent horizontal privilege escalation / cart spoofing.
  2. **Authenticate & Inject:** After validating the caller's JWT or session token, `api-gateway` injects the verified subject as `X-User-Id` on upstream requests to `cart-service`.
  3. **Network Isolation:** In Kubernetes/production, network policies restrict port `8083` to `api-gateway` and authorized internal callers (such as `order-service`).
- **Local Development:** During Phase 3 (before `api-gateway` authentication is wired), local callers and integration tests pass `X-User-Id` directly to `127.0.0.1:8083`.

### Failure Behavior Matrix (Redis & Catalog)

| Failure Scenario | `cart-service` Behavior | HTTP Response |
| :--- | :--- | :--- |
| **Redis unavailable / timeout on cart read or write** | Fail closed; `/actuator/health` reports `redis: DOWN` | `503 Service Unavailable` (`CART_UNAVAILABLE`, RFC 7807 `ProblemDetail`) |
| **Redis cache `SET` fails after `catalog-service` `200 OK`** | Log warning and still return enriched cart response (graceful degradation) | `200 OK` |
| **`catalog-service` unavailable / timeout (`2s` connect, `3s` read) on cache miss** | Fail closed — never fabricate `$0` prices or partial totals | `503 Service Unavailable` (`CATALOG_UNAVAILABLE`) |
| **`catalog-service` unavailable while all cart items are warm in Redis cache** | Serve directly from `cart:product:{productId}` (cache hits succeed!) | `200 OK` |
| **`catalog-service` returns `404` on `POST`/`PUT` (add/update)** | Reject write; do not add nonexistent/inactive product to cart | `404 Not Found` (`PRODUCT_NOT_FOUND`) |
| **`catalog-service` returns `404` on `GET /cart` (product deactivated later)** | Mark line item `available: false`, `unitPriceCents: null`, exclude from subtotals | `200 OK` (user can inspect & remove item) |

---

## 6. Proposed Test Suite (Testcontainers)

- **Unit Tests:** Cart validation (`userId`, `productId`, `quantity` bounds, max items), subtotal grouping across currencies, cache hit/miss metric math, and `404`/`503` mapping.
- **Integration Tests (Real `redis:7.4.2-alpine` Testcontainer + stubbed HTTP `catalog-service`):**
  1. Add, increment, set quantity, remove, and clear cart operations using Redis `HASH` (`cart:{userId}`).
  2. 7-day sliding TTL verified on every write (`TTL > 604700s`), and not extended on read.
  3. Concurrent multi-thread add/update calls on different products inside the same cart produce zero lost updates.
  4. `Idempotency-Key` replay on `POST /cart/items` returns stored response without double-incrementing quantity.
  5. Cache-aside hit/miss behavior: first `GET /cart` calls `catalog-service` (miss), second `GET /cart` serves from `cart:product:{id}` (hit, 0 catalog calls), TTL expiry triggers refresh, and `/actuator/prometheus` exposes `cart_catalog_cache_requests_total` and `cart_catalog_cache_hit_ratio`.
  6. Deactivated (`404`) product in cart renders `available: false` without failing `GET /cart`, and `catalog-service` outage on cache miss returns `503`.

---

## 7. Approved Decisions (Locked for Prompt 3.2)

1. **Redis Data Structure:** Approved — `HASH` per cart (`cart:{userId}`, `field = productId`, `value = quantity`) with atomic Lua scripts for mutations, 7-day sliding TTL, and `POST` idempotency.
2. **User Identity Header:** Approved — `X-User-Id` header (`GET /cart`, `POST /cart/items`, `PUT /cart/items/{productId}`, `DELETE /cart/items/{productId}`, `DELETE /cart`), propagated by `api-gateway` in production after stripping untrusted client headers.
3. **Idempotency Scope:** Approved — mandatory `Idempotency-Key` header on `POST /cart/items` only (atomic Lua check with SHA-256 request fingerprint, 24h TTL, `409 Conflict` on payload mismatch); `PUT` and `DELETE` are naturally idempotent and do not require `Idempotency-Key`.
