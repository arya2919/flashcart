# Phase 15.1 — FlashCart Storefront Frontend Design (`docs/plans/p15-frontend.md`)

**Status:** Approved & Finalized (2026-12-14)  
**Scope:** Finalized architecture, contracts, testing, and deployment specification for `frontend/` consuming FlashCart's API Gateway at `http://localhost:8080/api`. No backend redesign, no real authentication, no unnecessary dependencies.

### Approved Decisions
- **Stack:** React 19, TypeScript (strict), Vite 6, TanStack Query v5 (all server state), React Router v7, **CSS Modules** (with CSS custom properties—no heavy UI component libraries), and **handwritten typed `fetch` clients + Zod runtime validation**.
- **Identity:** Development-only stable `X-User-Id` persisted in `localStorage` with an explicit Dev Identity switcher.
- **Checkout Idempotency:** Persistent `CheckoutAttempt` (`idempotencyKey`, `payloadHash`, `payload`, `state`) across retries and refreshes; reuse key on identical retries/uncertain outcomes, mint a new key only when the user explicitly accepts updated prices/payloads.
- **Live Order Tracking:** Header-compatible `fetch()` + `ReadableStream` SSE client (`X-User-Id` + monotonic `Last-Event-ID` deduplication) with automatic fallback to `GET /api/orders/:id/status` (`If-None-Match` / `ETag` polling).
- **Testing & Deployment:** Vitest + React Testing Library + MSW; Vite dev proxy on port `3000`; multi-stage `node:22-alpine` -> `nginxinc/nginx-unprivileged:1.27-alpine` (`linux/arm64`, non-root) behind Traefik Ingress (`/` -> frontend, `/api` -> `api-gateway`).

---

## 1. Tech Stack & Typed API Client Strategy

| Layer | Choice | Why |
| :--- | :--- | :--- |
| **Framework & Build** | React 19 + TypeScript (strict) + Vite 6 | Fast HMR, native ESM, small static bundle for Nginx serving. |
| **Server State** | TanStack Query v5 | Built-in caching, deduplication, stale-while-revalidate, mutation states, and clean polling fallback. |
| **Routing** | React Router v7 (Data/BrowserRouter) | Standard URL-driven search params (`?q=&category=&sort=&page=`) and clean deep links to `/products/:id` and `/orders/:id`. |
| **API Client & Validation** | **Handwritten `fetch` client + Zod v3 schemas** | Inspected all `pom.xml` files: **no OpenAPI/springdoc specs exist** in the repo. Adding OpenAPI generators would touch backend modules (out of scope). Handwritten typed clients validated with Zod enforce runtime contract safety and catch schema drift immediately. |
| **Styling** | Lightweight CSS Modules + CSS custom properties (design tokens) | Zero runtime overhead, full control over responsive grid, contrast, and focus rings without heavy UI-kit bloat. |

---

## 2. Verified Gateway Routes, DTOs & Error Contracts

Grounded directly in `GatewayRoutesConfig.java`, service controllers, and Java `record` DTOs:

| Feature | Method & Gateway Path | Request / Query Params | Response DTO & Status | Rate Limit |
| :--- | :--- | :--- | :--- | :--- |
| **Search** | `GET /api/search` | `q`, `category` (UUID), `currency`, `minPrice`, `maxPrice`, `page`, `size`, `sort` | `200` `PagedResponse<SearchProductItem>` (`items`, `page`, `size`, `totalElements`, `totalPages`, `hasNext`, `hasPrevious`; item has `id`, `sku`, `name`, `description`, `priceCents`, `currency`, `categoryId`, `status`, `score`, `highlights`) | `20/s` burst `40` |
| **Categories** | `GET /api/catalog/categories` | — | `200` `CategoryResponse[]` (`id`, `name`, `slug`) | `20/s` burst `40` |
| **Product Detail** | `GET /api/catalog/products/{id}` | — | `200` `ProductResponse` (`id`, `sku`, `name`, `description`, `priceCents`, `currency`, `categoryId`, `status`, `version`, `createdAt`, `updatedAt`) | `20/s` burst `40` |
| **Get Cart** | `GET /api/cart` | Header: `X-User-Id` | `200` `CartResponse` (`userId`, `items: CartItemResponse[]`, `itemCount`, `totalQuantity`, `subtotalsByCurrency`, `stale: boolean`) | `20/s` burst `40` |
| **Add Cart Item** | `POST /api/cart/items` | Headers: `X-User-Id`, `Idempotency-Key`; Body: `{ productId, quantity }` | `200` `CartResponse` | `10/s` burst `20` |
| **Update Cart Item** | `PUT /api/cart/items/{productId}` | Header: `X-User-Id`; Body: `{ quantity }` | `200` `CartResponse` | `10/s` burst `20` |
| **Remove / Clear Cart** | `DELETE /api/cart/items/{productId}` / `DELETE /api/cart` | Header: `X-User-Id` | `200` `CartResponse` / `204` | `10/s` burst `20` |
| **Create Order** | `POST /api/orders` | Headers: `X-User-Id`, `Idempotency-Key`; Body: `{ expectedCurrency, items: [{ productId, quantity, expectedUnitPriceCents }] }` | **`202`** (new) or **`200`** (idempotent replay) `OrderResponse` (`id`, `userId`, `status`, `totalCents`, `currency`, `version`, `items`, `history`) | `2/s` burst `5` (fail-closed) |
| **List / Get Order** | `GET /api/orders?page=&size=` / `GET /api/orders/{id}` | Header: `X-User-Id` | `200` `PagedResponse<OrderSummaryResponse>` / `OrderResponse` | `20/s` burst `40` |
| **Order Status (ETag)** | `GET /api/orders/{id}/status` | Headers: `X-User-Id`, optional `If-None-Match` | `200` `OrderStatusResponse` (`orderId`, `status: Placed\|Processing\|Confirmed\|Cancelled`, `message`, `updatedAt`, `history: [{ status, occurredAt }]`) + `ETag`, or `304` | `20/s` burst `40` |
| **Order Live SSE** | `GET /api/orders/{id}/events` | Headers: `X-User-Id`, `Accept: text/event-stream`, optional `Last-Event-ID` | `200` `text/event-stream` (`id:<seq>`, `event:order-status`, `data:{ orderId, eventSeq, status, message, timestamp }`, heartbeat `:keepalive` every 15s) | `20/s` burst `40` (no response timeout) |

- **Error Contract:** All services and `api-gateway` return RFC 7807 `ProblemDetail` (`type`, `title`, `status`, `detail`, `instance`, optional `errorCode`, plus `X-Request-Id` response header). The API client normalizes every non-2xx response into a typed `ApiError` preserving `status`, `errorCode`, `detail`, `requestId`, and `retryAfterSeconds`.

---

## 3. Development-Only Identity (`X-User-Id`)

- On first visit, `src/lib/identity.ts` generates a stable development user ID (`dev-user-<short-uuid>`) persisted in `localStorage` under `flashcart.devUserId`.
- Every `/api/cart/**` and `/api/orders/**` request automatically attaches `X-User-Id`.
- A compact header badge clearly labels this as **Dev Identity** and allows switching user IDs (clearing TanStack Query cache + active checkout draft on switch) to demonstrate strict per-user cart/order isolation without real auth.

---

## 4. Resilient Checkout, Idempotency & Edge-Case Handling

### Persisting Checkout Attempt Across Retries & Refreshes
- Store active checkout draft in `sessionStorage` (`flashcart.checkoutAttempt.<userId>`):
  ```ts
  interface CheckoutAttempt {
    idempotencyKey: string;          // crypto.randomUUID()
    payloadHash: string;             // deterministic hash of sorted items + expectedCurrency
    payload: CreateOrderRequest;     // exact request body sent to POST /api/orders
    state: 'idle' | 'submitting' | 'uncertain' | 'price_changed';
    createdAt: string;
  }
  ```
- **Rule:** If the user refreshes or retries the exact same cart contents (`payloadHash` matches), reuse the **same** `idempotencyKey`. Mint a **new** `idempotencyKey` ONLY when the cart items/quantities/prices intentionally change (preventing `409 IDEMPOTENCY_CONFLICT`).

### Edge-Case Matrix
| Scenario | Backend Signal | Frontend Behavior |
| :--- | :--- | :--- |
| **Async Order Accepted** | `HTTP 202` (new) or `HTTP 200` (replay) | Clear `CheckoutAttempt`, best-effort `DELETE /api/cart`, invalidate `['cart']` & `['orders']`, navigate to `/orders/:id` with immediate live tracking. |
| **Price or Currency Drift** | `HTTP 409` (`PRICE_MISMATCH` / `CURRENCY_MISMATCH`) | Show banner explaining prices changed since cart load; refetch authoritative `GET /api/catalog/products/:id` & `GET /api/cart`; display updated total; require explicit click ("Accept Updated Prices & Place Order") which mints a **new** `Idempotency-Key`. |
| **Stale Cart Fallback** | `CartResponse.stale === true` or `CartItemResponse.stale === true` | Show non-blocking warning ("Showing cached prices—Catalog is temporarily degraded"); on Checkout, disable submit until user clicks **Refresh Prices** and receives `stale: false` (never submit stale prices blindly). |
| **Multi-Currency Cart** | `Object.keys(subtotalsByCurrency).length > 1` | `order-service` enforces single-currency orders; warn user on Cart/Checkout to keep items in one currency before checkout. |
| **Rate Limited** | `HTTP 429` (+ `Retry-After`) | Preserve `CheckoutAttempt` and `Idempotency-Key`; disable submit button with live countdown (`Retry-After` seconds, fallback `2s`); never auto-retry `POST /api/orders` in a tight loop. |
| **Uncertain Checkout Outcome** | Network error, client timeout, or `502`/`503`/`504` on `POST /api/orders` | Mark attempt `state = 'uncertain'`; preserve exact `idempotencyKey` + `payload`; show recovery panel with two safe actions: **(1) Retry Safely** (resends exact `Idempotency-Key` -> returns `200` if already created or `202` if not) and **(2) Check My Orders** (`GET /api/orders`). |

---

## 5. Header-Compatible SSE + `Last-Event-ID` + Polling Fallback

- **Why not native `EventSource`?** Browser `new EventSource(url)` cannot set custom `X-User-Id` or initial `Last-Event-ID` headers.
- **Implementation (`src/api/orderStream.ts`):**
  1. Uses `fetch('/api/orders/:id/events', { headers: { 'Accept': 'text/event-stream', 'X-User-Id': userId, ...(lastEventId ? { 'Last-Event-ID': lastEventId } : {}) }, signal: abortController.signal })`.
  2. Parses `id:`, `event:`, `data:` frames incrementally from `response.body.getReader()` (ignoring `:keepalive` heartbeat comments).
  3. Tracks the highest monotonic `eventSeq` (`lastEventId`) and deduplicates frames by `eventSeq`.
  4. On stream close before a terminal status (`Confirmed` or `Cancelled`), reconnects with bounded exponential backoff (`1s, 2s, 4s, 8s`, max 5 retries) passing `Last-Event-ID`.
  5. **Polling fallback:** If SSE fails (`429`, `5xx`, stream unsupported, or reconnect budget exhausted), seamlessly switches to TanStack Query polling on `GET /api/orders/:id/status` (every `3s`, sending `If-None-Match: <etag>` when available and stopping automatically on `Confirmed`/`Cancelled`), while surfacing a subtle connection badge (`Live` vs. `Polling`).

---

## 6. Pages, Component Structure, Query Keys & Accessibility

### Routes & Structure (`frontend/src/`)
```text
frontend/src/
├── api/          # client.ts, schemas.ts (Zod), catalog.ts, cart.ts, orders.ts, orderStream.ts
├── lib/          # identity.ts, money.ts (integer cents formatter), checkoutStorage.ts, queryKeys.ts
├── components/   # Layout, Header (DevUserSwitcher + CartBadge), PriceTag, ErrorBanner, StatusStepper, Pagination
├── pages/
│   ├── SearchPage.tsx        # /              (search box, category filter, price range, sort, results grid, pagination)
│   ├── ProductDetailPage.tsx # /products/:id  (details, authoritative price, quantity stepper, Add to Cart)
│   ├── CartPage.tsx          # /cart          (items, qty updates, remove, stale warning, subtotals, Proceed to Checkout)
│   ├── CheckoutPage.tsx      # /checkout      (order summary, currency/stale guards, idempotent submit, 409/429/uncertain UX)
│   ├── OrderTrackingPage.tsx # /orders/:id    (live SSE stepper Placed->Processing->Confirmed/Cancelled, history, polling fallback)
│   └── OrdersListPage.tsx    # /orders        (paginated user order history linking to /orders/:id)
```

### TanStack Query Keys (`src/lib/queryKeys.ts`)
- `['categories']` (`staleTime: 5m`)
- `['search', { q, category, currency, minPrice, maxPrice, page, size, sort }]` (`staleTime: 15s`, `placeholderData: keepPreviousData`)
- `['product', productId]` (`staleTime: 30s`)
- `['cart', userId]` (`staleTime: 10s`)
- `['orders', userId, { page, size }]` (`staleTime: 15s`)
- `['order', userId, orderId]` / `['orderStatus', userId, orderId]`

### Responsive Styling & Accessibility
- Mobile-first CSS Grid (`320px` -> `768px` -> `1200px`), semantic landmarks (`<header>`, `<nav>`, `<main>`), visible `:focus-visible` outlines, labeled form controls, `aria-live="polite"` on order status updates and cart toast announcements, and `aria-busy` on pending actions.

---

## 7. Testing, Environment Config & Kubernetes Deployment

- **Testing (Vitest + React Testing Library + MSW):**
  - Zod schema parsing & integer money formatting (`cents -> $24.99` without float drift).
  - Search filters, pagination, and PDP Add-to-Cart with `Idempotency-Key`.
  - Checkout: `202` success, `200` idempotent replay after refresh, `409` price drift -> refresh -> new key, `stale: true` guard, `429` cooldown, and uncertain network-failure safe retry.
  - Order tracking: `fetch` SSE streaming, `Last-Event-ID` reconnect deduplication, and automatic fallback to `/status` polling.
- **Environment Configuration:**
  - `VITE_API_BASE_URL` defaults to `""` (relative `/api/...`).
  - `vite.config.ts` runs on port **`3000`** (matching `api-gateway`'s `GATEWAY_CORS_ALLOWED_ORIGINS`) and proxies `/api` -> `http://127.0.0.1:8080` so local dev is same-origin (giving JS full access to `ETag` and `Retry-After` headers).
- **Kubernetes Deployment (`frontend/Dockerfile` + `deploy/k8s/`):**
  - Multi-stage `node:22-alpine` (build) -> `nginxinc/nginx-unprivileged:1.27-alpine` (`linux/arm64`, non-root UID `101`, `readOnlyRootFilesystem: true` + `emptyDir` for `/tmp` and `/var/cache/nginx`, SPA fallback `try_files $uri /index.html`, `ClusterIP:8080`, `64Mi/128Mi` RAM).
  - Traefik Ingress routes `/api` (`Prefix`) -> `api-gateway:8080` and `/` (`Prefix`) -> `frontend:8080` (same-origin, zero CORS overhead, SSE streaming preserved).

---

## 8. Identified Backend API Gaps (No Backend Redesign)

1. **No OpenAPI Specs:** Neither `springdoc-openapi` nor static OpenAPI YAML exists in the backend; handled cleanly via handwritten clients + Zod validation.
2. **CORS Header Exposure (`api-gateway/src/main/resources/application.yml`):** `exposedHeaders` only lists `X-Request-Id` (omitting `ETag` and `Retry-After`), and `allowedHeaders` omits `If-None-Match`. Same-origin deployment (Vite dev proxy locally; Traefik Ingress in Kubernetes) avoids CORS completely; cross-origin deployments would need those headers added later.
3. **No Public Inventory Stock Count:** `inventory-service` is intentionally blocked at the gateway; PDP shows `ProductStatus` (`ACTIVE`) rather than exact unit count, and `OUT_OF_STOCK` surfaces cleanly as a `Cancelled` order outcome during Saga execution.
4. **Decoupled Cart Clearing:** `POST /api/orders` does not clear Redis cart state in `cart-service`; frontend triggers a best-effort `DELETE /api/cart` upon `202`/`200` order acceptance.
5. **No Product Image URLs:** `ProductResponse` and `SearchProductItem` do not include image URLs; frontend renders clean deterministic SVG/typographic placeholders by category/SKU.

---

*Finalized and approved (2026-12-14). Ready for Phase 15 implementation checkpoints.*
