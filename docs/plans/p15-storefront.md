# Phase 15.3 — Search, Product Detail & Cart Pages Plan (`docs/plans/p15-storefront.md`)

**Status:** Completed (2026-12-14)  
**Depends On:** Verified `frontend/` scaffold and `GatewayApiClient` from [p15-api-client.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p15-api-client.md)  
**Scope:** Implement Search (`/`), Product Detail (`/products/:id`), and Cart (`/cart`) pages, live header Cart badge + Dev User switcher, CSS Modules styling, and Vitest + React Testing Library tests. Checkout & Order Tracking follow in Prompt 15.4.

---

## 1. Testing Dev Dependencies to Add

Add lightweight React Testing Library packages to `frontend/package.json` (`devDependencies` only):
- `@testing-library/react`, `@testing-library/user-event`, `@testing-library/jest-dom`

---

## 2. Files to Create / Update Under `frontend/src/`

### Shared Utilities & Components
- `src/lib/highlights.ts` — Safe highlight tokenizer parsing **only** literal `<em>...</em>` tags into `{ text: string; highlighted: boolean }[]`. Never uses `dangerouslySetInnerHTML`; any `<script>`, `<img onerror=...>`, or other HTML tags render strictly as escaped plain text.
- `src/lib/useDebouncedValue.ts` — `300ms` debounce hook for search input.
- `src/components/HighlightText.tsx` — Renders safe highlight segments using `<mark>` for matched tokens.
- `src/components/ErrorBanner.tsx` (+ `.module.css`) — Accessible `role="alert"` error banner showing `ApiError` detail, `X-Request-Id`, and optional Retry action.
- `src/components/Pagination.tsx` (+ `.module.css`) — Accessible pagination bar (`Previous` / `Next` + page summary).

### Storefront Pages
1. **`src/pages/SearchPage.tsx` (+ `.module.css`) — `/`:**
   - Search input (`300ms` debounce) synced with URL search params (`q`, `category`, `currency`, `minPrice`, `maxPrice`, `sort`, `page`).
   - Category dropdown (`GET /api/catalog/categories`), currency filter (`USD`/`EUR`/All), min/max price inputs (converted safely to integer minor units), and sort select.
   - Passes TanStack Query's `signal` (`AbortSignal`) to `searchProducts()` so superseded in-flight requests abort automatically.
   - Renders safe highlight snippets, formatted integer-cent price, SKU, status, and links to `/products/:id`.
   - Responsive CSS Grid + accessible loading, empty, and retryable error states.
2. **`src/pages/ProductDetailPage.tsx` (+ `.module.css`) — `/products/:id`:**
   - Fetches `GET /api/catalog/products/:id` with loading, 404/error, and retry states.
   - Displays name, SKU, description, status badge, authoritative price & currency, quantity input (`1–99`), and **Add to Cart** button (disabled if `status !== 'ACTIVE'`).
   - **Idempotent Add-to-Cart:** Retains the same `Idempotency-Key` across retries of a failed `(productId, quantity)` attempt; generates a fresh key only after a successful response or when `productId`/`quantity` changes.
   - Updates `queryKeys.cart(userId)` immediately (`setQueryData`) and invalidates `queryKeys.cart(userId)`, announcing confirmation in an `aria-live="polite"` region.
3. **`src/pages/CartPage.tsx` (+ `.module.css`) — `/cart`:**
   - Renders cart items with `-` / `+` quantity controls, Remove button, Clear Cart button, and **currency-grouped subtotals** (`subtotalsByCurrency`).
   - **Optimistic Updates, Rollback & Concurrent-Mutation Protection:**
     - Tracks per-product in-flight mutations (preventing overlapping updates to the same SKU) and total active mutation count.
     - `onMutate` cancels outgoing `queryKeys.cart(userId)` fetches, snapshots the previous `CartResponse`, and applies optimistic quantity/removal + recalculated totals immediately.
     - `onError` rolls back to the exact previous snapshot and surfaces an accessible `ErrorBanner`.
     - `onSettled` invalidates `queryKeys.cart(userId)` only when the last in-flight cart mutation completes (avoiding stale refetch races).
   - **Stale Prices & Unavailable Products:**
     - Displays a prominent warning banner with a **Refresh Prices** action when `cart.stale` or any `item.stale` is `true`.
     - Flags `item.available === false` items clearly with a quick **Remove** action and disables **Proceed to Checkout** while unavailable or stale items remain unresolved.
4. **`src/App.tsx` (+ `src/App.module.css`):**
   - Wires `SearchPage`, `ProductDetailPage`, `CartPage`, live Cart badge count from `queryKeys.cart(userId)`, and an interactive Dev User ID switcher (clearing/invalidating user-scoped queries on switch).

---

## 3. Automated Tests (`frontend/src/__tests__/`)

- `highlights.test.ts`: Verifies `<em>` highlight extraction and strict escaping of `<script>`, `<img onerror=...>`, and malformed tags.
- `SearchPage.test.tsx`: Verifies `300ms` debounce, category/currency/price filters, pagination, safe highlight rendering, and `AbortSignal` cancellation on rapid query changes.
- `ProductDetailPage.test.tsx`: Verifies price/currency display, idempotent add-to-cart reusing the same `Idempotency-Key` on retry and rotating after success, and cart cache update.
- `CartPage.test.tsx`: Verifies optimistic quantity update, rollback on server error, concurrent-mutation protection, currency-grouped subtotals, `stale: true` banner + refresh, and `available: false` product handling.

---

## 4. Verification Commands

```bash
npm --prefix frontend test
npm --prefix frontend run typecheck
npm --prefix frontend run build
```

---

*Awaiting explicit user approval before installing RTL dev dependencies and implementing the Search, Product Detail, and Cart pages.*
