# Phase 15.2 — Frontend Scaffold & Typed Gateway API Client Plan (`docs/plans/p15-api-client.md`)

**Status:** Completed (2026-12-14)  
**Depends On:** Approved [p15-frontend.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p15-frontend.md)  
**Scope:** Scaffold `frontend/` (React, TypeScript, Vite, TanStack Query, React Router, CSS Modules, Zod, Vitest) with `package-lock.json` and implement the verified, tested gateway API client. No storefront page implementations beyond minimal shell/routes yet (pages follow in Prompt 15.3+).

---

## 1. Files to Create

```text
frontend/
├── package.json                  # React 19, TS, Vite 6, TanStack Query v5, React Router v7, Zod, Vitest
├── package-lock.json             # Reproducible lockfile generated via npm install
├── tsconfig.json                 # Strict TypeScript config
├── vite.config.ts                # Port 3000, /api -> http://127.0.0.1:8080 proxy, Vitest config
├── .env.example                  # VITE_API_BASE_URL= (empty = same-origin /api proxy)
├── index.html
└── src/
    ├── main.tsx                  # QueryClientProvider (retry: false — single retry owner) + BrowserRouter
    ├── App.tsx                   # Minimal shell with Dev Identity indicator & placeholder routes
    ├── styles/
    │   ├── tokens.css            # Design tokens (colors, spacing, radii, typography)
    │   └── global.css            # Base reset & accessible :focus-visible styles
    ├── lib/
    │   ├── identity.ts           # Stable localStorage dev X-User-Id (dev-user-<uuid>) + validator/switcher
    │   ├── requestId.ts          # Validates or generates UUID X-Request-Id per logical request
    │   ├── money.ts              # Safe integer minor-unit formatter (cents -> formatted currency)
    │   └── queryKeys.ts          # Centralized TanStack Query key factory
    ├── api/
    │   ├── errors.ts             # ApiError class, ProblemDetail parser, Retry-After parser (seconds & HTTP-date)
    │   ├── schemas.ts            # Zod schemas for all verified gateway/service DTOs & ProblemDetail
    │   ├── client.ts             # Core fetch client: base URL, headers, timeout, AbortSignal, 304, single GET retry
    │   ├── catalog.ts            # searchProducts, listCategories, getProduct
    │   ├── cart.ts               # getCart, addCartItem, updateCartItem, removeCartItem, clearCart
    │   └── orders.ts             # createOrder (202/200), listOrders, getOrder, getOrderStatus (304/ETag)
    └── __tests__/
        ├── client.test.ts        # Vitest suite covering 200, 202, 304, 404, 409, 429, 503, timeout, abort, invalid JSON/schema, retry policy
        └── identity.test.ts      # Stable X-User-Id persistence & X-Request-Id validation/generation
```

---

## 2. Key Design Contracts

### Single Retry Owner & Safe Retry Policy
- **Owner:** `src/api/client.ts` is the sole retry owner. `QueryClient` is configured with `defaultOptions: { queries: { retry: false }, mutations: { retry: false } }` so TanStack Query never stacks retries on top of the HTTP client.
- **Eligible GET Retries:** Only `GET` requests encountering a **network error**, **client timeout**, or **`502`/`503`/`504`** are retried **at most once** (`maxRetries = 1`, max 2 total attempts) with a short bounded delay (`150ms` default, configurable to `0ms` in unit tests) while respecting caller `AbortSignal`.
- **No Mutation Retries:** `POST`, `PUT`, `PATCH`, and `DELETE` are **never** automatically retried by the client (preserving explicit user-controlled idempotent checkout retries).
- **No `4xx` Retries:** `400`, `401`, `403`, `404`, `409`, and `429` fail fast immediately with a typed `ApiError` (attaching parsed `retryAfterSeconds` on `429`).

### Request Headers, Cancellation, Timeouts & HTTP `304`
- **Headers:** Automatically injects `X-User-Id` (when `includeUserId: true`), `X-Request-Id` (validated caller value or freshly generated `crypto.randomUUID()`), `Idempotency-Key` (when provided), `If-None-Match` (for conditional status checks), and `Accept: application/json`.
- **Timeout + Cancellation:** Combines caller `AbortSignal` with an internal per-attempt timeout (`default 8000ms`) so either a timeout or caller unmount aborts `fetch` immediately and cleanly.
- **HTTP `304 Not Modified`:** Handled explicitly before JSON parsing; returns `{ status: 304, notModified: true, data: undefined, etag, requestId }` so callers preserve their cached `OrderStatusResponse`.

### Error Normalization (`ApiError`)
- Parses RFC 7807 `ProblemDetail` (`application/problem+json` or JSON with `status`/`title`/`detail`/`errorCode`).
- Distinguishes `kind`: `'http' | 'network' | 'timeout' | 'aborted' | 'invalid_response'`.
- Preserves `status`, `errorCode`, `title`, `detail`, `requestId` (from response `X-Request-Id` or sent `X-Request-Id`), `retryAfterSeconds`, and raw `problem` properties.

### OpenAPI Decision
- **Not adding OpenAPI generation** (per approved `p15-frontend.md`: no OpenAPI/springdoc specs exist in the backend, and backend changes are out of scope). Handwritten TypeScript models + Zod schemas give equivalent compile-time and runtime contract safety.

---

## 3. Verification Plan

```bash
cd frontend
npm install
npm test
npm run typecheck
npm run build
```

All Vitest cases must pass covering: `200`, `202`, `304`, `404`, `409`, `429` (`Retry-After`), `503` (GET 1-retry pass/fail + POST 0-retry), timeout, caller abort, invalid JSON / Zod schema mismatch, and `X-User-Id` / `X-Request-Id` handling.

---

*Awaiting explicit user approval before scaffolding `frontend/` and installing npm dependencies.*
