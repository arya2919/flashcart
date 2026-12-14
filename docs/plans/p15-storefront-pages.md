# Phase 15.2–15.3 — Frontend Scaffold, Typed API Client & Search/PDP/Cart Pages (`docs/plans/p15-storefront-pages.md`)

**Status:** Proposed (Awaiting Approval)  
**Depends On:** [p15-frontend.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p15-frontend.md)  
**Note:** `frontend/` does not exist on disk yet, so this plan includes the lightweight Vite/React/TypeScript scaffold and Zod-validated API client alongside the Search, Product Detail, and Cart pages.

---

## 1. Files to Create Under `frontend/`

### Scaffold & Config
- `frontend/package.json` — React 19, TypeScript, Vite 6, `@tanstack/react-query`, `react-router-dom`, `zod`; devDependencies: `vitest`, `jsdom`, `@testing-library/react`, `@testing-library/user-event`, `@testing-library/jest-dom`, `msw`.
- `frontend/tsconfig.json`, `frontend/vite.config.ts` (port `3000`, `/api` proxy -> `http://127.0.0.1:8080`, Vitest jsdom config), `frontend/index.html`.

### Core Lib & Typed API Client
- `frontend/src/lib/identity.ts` — Stable dev-only `X-User-Id` persisted in `localStorage` + switcher support.
- `frontend/src/lib/money.ts` — Safe integer minor-unit formatting (`priceCents` + `currency` -> `$24.99`).
- `frontend/src/lib/queryKeys.ts` — TanStack Query key factory (`categories`, `search`, `product`, `cart`).
- `frontend/src/lib/highlights.ts` — **Safe highlight tokenizer** parsing *only* `<em>...</em>` tags into React text/element segments (never `dangerouslySetInnerHTML`, neutralizing any `<script>` or arbitrary HTML).
- `frontend/src/api/schemas.ts` — Zod schemas matching actual backend DTOs (`CategoryResponse`, `ProductResponse`, `SearchProductItem`, `PagedResponse`, `CartResponse`, `CartItemResponse`, `ProblemDetail`).
- `frontend/src/api/client.ts` — Typed `fetch` wrapper attaching `X-User-Id`, `Idempotency-Key`, `AbortSignal`, normalizing RFC 7807 `ProblemDetail` + `X-Request-Id` + `Retry-After` into `ApiError`.
- `frontend/src/api/catalog.ts`, `frontend/src/api/cart.ts`.

### Shared UI & Layout
- `frontend/src/styles/tokens.css`, `frontend/src/styles/global.css` — Lightweight responsive CSS variables and accessible focus rings.
- `frontend/src/components/Layout.tsx` — Header with brand link, Dev User ID switcher, live Cart item count badge, and `<main>` landmark.
- `frontend/src/components/ErrorBanner.tsx`, `frontend/src/components/Pagination.tsx`.

### Pages (Prompt Goal)
1. **`frontend/src/pages/SearchPage.tsx` (`/`):**
   - URL-synced search query (`300ms` debounce), category select (`GET /api/catalog/categories`), currency filter, min/max price (converted safely to integer cents), sort select, and pagination.
   - Passes TanStack Query's `signal` (`AbortSignal`) to `fetch` so superseded in-flight searches cancel automatically.
   - Renders `highlights.name` / `highlights.description` via `lib/highlights.ts` (safe `<em>`-only parsing).
   - Responsive loading skeletons, empty state, and retryable error state.
2. **`frontend/src/pages/ProductDetailPage.tsx` (`/products/:id`):**
   - Fetches `GET /api/catalog/products/:id` with integer-cent price/currency display, SKU, status badge, quantity selector (`1–99`), and **Add to Cart**.
   - **Idempotent Add-to-Cart:** Retains a deterministic/persisted `Idempotency-Key` per pending add attempt so retries after network errors reuse the same key, and mints a fresh key only after a successful response or quantity change.
   - Invalidates/updates `queryKeys.cart(userId)` on success and shows accessible confirmation (`aria-live="polite"`).
3. **`frontend/src/pages/CartPage.tsx` (`/cart`):**
   - Renders items with quantity `-`/`+`/input controls, remove button, clear cart action, and **currency-grouped subtotals** (`subtotalsByCurrency`).
   - **Optimistic updates with rollback & concurrent-mutation protection:** Tracks in-flight per-product mutations, cancels outgoing `['cart', userId]` refetches (`queryClient.cancelQueries`), snapshots previous `CartResponse`, applies optimistic quantity/removal immediately, rolls back to snapshot on error with an accessible error banner, and always settles with `invalidateQueries` on completion.
   - **Stale & Unavailable UX:** Prominent warning banner when `cart.stale === true` or `item.stale === true` with a **Refresh Prices** button; visually flags `item.available === false` items with a quick Remove action and guards Proceed to Checkout.
4. Placeholder routes for `/checkout` and `/orders/:id` (ready for the next prompt).

---

## 2. Automated Tests (`frontend/src/__tests__/`)

Using Vitest + React Testing Library + MSW:
- `highlights.test.tsx`: Verifies `<em>` highlights render `<mark>`/`<em>` while arbitrary `<script>`, `<img onerror=...>`, and `<a>` tags are escaped as plain text.
- `SearchPage.test.tsx`: Verifies `300ms` debounce, filter changes (category/currency/minPrice/maxPrice), pagination, and `AbortSignal` cancellation on rapid typing.
- `ProductDetailPage.test.tsx`: Verifies price/currency rendering, add-to-cart with `Idempotency-Key` reuse on retry, and cache update.
- `CartPage.test.tsx`: Verifies optimistic quantity update, rollback on server `500` error, concurrent-mutation guard, currency-grouped subtotals, `stale: true` warning banner, and `available: false` item handling.

---

## 3. Verification Commands

```bash
cd frontend
npm test
npm run build
```

---

*Awaiting explicit user approval before creating `frontend/`, installing npm dependencies, and implementing the scaffold + Search, Product Detail, and Cart pages.*
