# Phase 15.4 — Checkout & Live Order Tracking Plan (`docs/plans/p15-checkout-tracking.md`)

**Status:** Completed (2026-12-14)  
**Depends On:** Verified storefront pages & API client from [p15-storefront.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p15-storefront.md)  
**Scope:** Implement Checkout (`/checkout`), Live Order Tracking (`/orders/:id`), Orders History (`/orders`), fetch-based SSE + ETag polling fallback, Vitest unit tests, and Playwright E2E tests.

---

## 1. Files to Create / Update Under `frontend/`

### Checkout Persistence & Order Stream
- `src/lib/checkoutStorage.ts` — Persists one immutable `CheckoutAttempt` (`{ idempotencyKey, payloadHash, payload, state, createdAt }`) per `userId` in `sessionStorage`, with deterministic payload hashing so retries and refreshes reuse the exact `Idempotency-Key` and payload.
- `src/api/orderStream.ts` — Fetch-based SSE client (`ReadableStream` parser) sending `Accept: text/event-stream`, `X-User-Id`, and monotonic `Last-Event-ID`; ignores `:keepalive` comments, deduplicates by `eventSeq`, reconnects with bounded backoff (`1s, 2s, 4s, 8s`), aborts cleanly on terminal status or navigation, and signals fallback to ETag polling when exhausted.

### Pages & Components
- `src/pages/CheckoutPage.tsx` (+ `.module.css`) — `/checkout`:
  - Renders authoritative cart summary, currency, and single-attempt `Idempotency-Key` state.
  - Guards against stale prices (`cart.stale` / `item.stale`), unavailable products (`!item.available`), and mixed currencies (`Object.keys(subtotalsByCurrency).length > 1`).
  - Prevents concurrent submissions (`inFlightRef` + disabled button + `aria-busy`).
  - Handles `202` (new) and `200` (replay): clears checkout attempt, best-effort `DELETE /api/cart`, invalidates `cart`/`orders` caches, navigates to `/orders/:id`.
  - Handles `409` (`PRICE_MISMATCH` / `CURRENCY_MISMATCH`): refreshes cart, displays price-change notice, requires explicit confirmation to start a new attempt with a fresh `Idempotency-Key`.
  - Handles `429`: preserves attempt + `Idempotency-Key` and displays `Retry-After` cooldown countdown.
  - Handles ambiguous outcomes (timeout / network error / `502`/`503`/`504`): marks attempt `uncertain`, blocks creating a brand-new key, and offers **(1) Retry Safely (same `Idempotency-Key`)** or **(2) Check My Orders (`/orders`)**.
- `src/pages/OrderTrackingPage.tsx` (+ `.module.css`) — `/orders/:id`:
  - Loads initial `GET /api/orders/:id/status` (capturing initial `ETag`) + `GET /api/orders/:id` (items/total).
  - Subscribes via `orderStream.ts` (`fetch` SSE with `X-User-Id` & `Last-Event-ID`) while non-terminal.
  - Falls back to sequential `setTimeout`-driven `GET /api/orders/:id/status` polling with `If-None-Match` (`304` preserves state, zero overlapping requests).
  - Stops all monitoring immediately upon terminal status (`Confirmed` or `Cancelled`) or unmount/navigation.
  - Displays public status stepper (`Placed -> Processing -> Confirmed / Cancelled`), chronological status history with timestamps, connection mode badge (`Live` / `Reconnecting` / `Polling`), and a calm **"Processing delayed"** notice during transient outages (never showing false payment failure).
- `src/pages/OrdersListPage.tsx` (+ `.module.css`) — `/orders`:
  - Paginated `GET /api/orders` list linking to `/orders/:id` for order lookup and recovery.
- `src/App.tsx` — Wires `CheckoutPage`, `OrderTrackingPage`, and `OrdersListPage` in place of placeholders.

---

## 2. Testing Strategy

### Unit & Component Tests (`frontend/src/__tests__/`)
- `checkoutStorage.test.ts` — Payload hashing, refresh persistence, key reuse vs. key rotation.
- `orderStream.test.ts` — Fetch SSE frame parsing, `X-User-Id` & `Last-Event-ID` headers, `eventSeq` deduplication, bounded reconnect, abort cleanup.
- `CheckoutPage.test.tsx` — Concurrent submission guard, `202`/`200` replay, `409` price drift, `429` cooldown, uncertain timeout retry with same key.
- `OrderTrackingPage.test.tsx` — Live SSE updates, fallback to non-overlapping `ETag` `304`/`200` polling, terminal stop, delayed-processing messaging during outages.

### Playwright E2E Suite (`frontend/playwright.config.ts`, `frontend/e2e/checkout-tracking.spec.ts`)
- Add `@playwright/test` (`devDependencies`) and install headless Chromium.
- Scenarios:
  1. **Happy Path (Live Backend):** Search -> PDP -> Add to Cart -> Checkout (`202`) -> Live SSE tracking to `Confirmed` against real gateway at `http://127.0.0.1:8080`.
  2. **Simulated Payment Decline (Live Backend):** Toggle `payment-service` sim-gateway mode to `DECLINE` via protected `POST /sim-gateway/admin/mode` (using `PAYMENT_SIM_ADMIN_TOKEN`, always restored to `SUCCESS` in `finally`), place order, verify terminal `Cancelled` status and stock restoration.
  3. **Double Submission / Refresh Persistence:** Rapid double-click & refresh reuse exact `Idempotency-Key` -> single order created (`200` replay).
  4. **Checkout Timeout / Safe Retry:** Intercept first `POST /api/orders` to fail/timeout -> UI enters `uncertain` state -> click Retry Safely -> sends exact same `Idempotency-Key` and navigates to `/orders/:id`.
  5. **SSE Disconnect & `Last-Event-ID` Reconnect:** Drop first SSE stream after `Placed` -> client reconnects with `Last-Event-ID` -> deduplicates and finishes at `Confirmed`.
  6. **SSE Failure -> ETag Polling Fallback:** Return `503` on `/events` -> client falls back to `GET /status` with `If-None-Match` (`304` -> `200 Confirmed`) without overlapping requests.

---

## 3. Verification Commands

```bash
npm --prefix frontend test
npm --prefix frontend run typecheck
npm --prefix frontend run build
npm --prefix frontend run test:e2e
```

---

*Awaiting explicit user approval before implementing Checkout, Order Tracking, and Playwright E2E tests.*
