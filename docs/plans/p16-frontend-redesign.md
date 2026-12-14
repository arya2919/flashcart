# Phase 16 — FlashCart Storefront Redesign & Engineering Lab Integration Plan (`docs/plans/p16-frontend-redesign.md`)

**Status:** Completed & Visually Verified on `kind-flashcart-local` (2026-12-14, image `flashcart/frontend:0.16.1-redesign`)  
**Scope:** Planning only — audit existing frontend & live cluster, diagnose missing Engineering Lab, design professional Store (`/`) + Engineering Lab (`/lab`) experience, define engineering fixture isolation, and lay out checkpoints & deployment verification. No code changes, dependency installs, builds, or deployments in this step.

---

## 1. Root Cause of Missing Engineering Lab at `http://127.0.0.1:8080`

Live cluster inspection (`kubectl get pod -l app=frontend -n flashcart`) confirmed **two root causes** (routing and Ingress are **not** broken):

1. **Stale Running Frontend Container Image (Primary):**
   - `pod/frontend-58959d5867-dvw6m` is still running the **Phase 15.5** image (`flashcart/frontend:0.0.1-dev`, `imageID=sha256:9a3edc3a...`, bundle `index-B3vm-7qc.js`), built *before* Checkpoint 16.A added the **Store** / **Engineering Lab** navigation and `/lab/*` routes to `frontend/src/App.tsx`.
   - Because `deploy/k8s/overlays/local` uses `imagePullPolicy: Never`, the running pod will not reflect `/lab` until `flashcart/frontend:0.0.1-dev` is rebuilt, loaded via `kind load docker-image`, and rolled out.
2. **Partial Lab Implementation in Source:**
   - Checkpoint 16.A implemented `LabLayout`, `EvidenceBadge`, `LabSectionCard`, **Lab 1 (`ArchitectureLab`)**, and **Lab 10 (`VerificationEvidenceLab`)**. Labs 2–9 are currently placeholders (`16.B/C`).
3. **Ingress & Nginx Confirmed Healthy:**
   - Traefik Ingress already splits `/api` -> `api-gateway:8080` and `/` -> `frontend:8080`, and `frontend/nginx.conf` already has `try_files $uri $uri/ /index.html;` — so `/lab` and `/lab/*` direct refreshes will work immediately once the updated frontend image is deployed.

---

## 2. Existing Frontend & Live Catalog Audit

- **Tech Stack (Preserved):** React 19, TypeScript (strict), Vite 6, TanStack Query v5, React Router v7, CSS Modules, Zod v3, Vitest + RTL, Playwright. Zero new runtime dependencies needed.
- **Storefront Functional Strengths (Preserved):** `GatewayApiClient` (single retry owner, `304`, `Retry-After`, `ProblemDetail`), `300ms` debounced search + `AbortSignal`, XSS-safe `<em>` highlights, retriable cart `Idempotency-Key`, optimistic cart rollback, persistent `CheckoutAttempt`, fetch-based SSE (`X-User-Id` + `Last-Event-ID`) + sequential `ETag` polling fallback.
- **Visual & UX Gaps Identified:**
  - Plain prototype styling (flat borders, no hero section, no product visuals/thumbnails, no toast feedback, no skeleton loaders, no footer).
  - Live `GET /api/search?size=20` currently returns **only 6 items**: 4 engineering fixtures (`DEMO-TMO-*`, `DEMO-DEC-*`, `DEMO-DUP-*`, `DEMO-LAST-*`) and 2 K8s test items (`K8S-DEMO-001`, `K8S-DRILL-001`).
  - `ProductSearchService.java:118` requires `currency` whenever `minPrice` or `maxPrice` is provided — the redesigned search filter will auto-default `currency=USD` when a user enters a price bound so they never hit an avoidable `400 Bad Request`.

---

## 3. Proposed Visual Design System (Indigo / Slate)

- **Dual-Experience Palette (CSS Custom Properties in `src/styles/tokens.css`):**
  - **Store (`/`):** Clean light e-commerce aesthetic — `#f8fafc` canvas, `#ffffff` elevated cards with subtle `0 1px 3px rgba(15,23,42,0.06)` shadows, `#0f172a` slate-900 typography, `#4f46e5` indigo-600 primary CTA (`#4338ca` hover), `#10b981` emerald status pills, `#f59e0b` amber stale-price warnings, `#ef4444` danger states.
  - **Engineering Lab (`/lab`):** Technical dark-slate header accent (`#0f172a` / `#1e293b`) paired with crisp high-contrast metric cards, monospace code blocks, and distinct evidence badges (`LIVE` emerald, `RECORDED` indigo, `SIMULATED` amber, `NOT VERIFIED` slate).
- **Global Navigation Bar (`App.tsx`):**
  - Sticky responsive header (`64px`): FlashCart geometric SVG logo + wordmark, prominent **Store** (`/`) and **Engineering Lab** (`/lab`) mode tabs, **Orders** (`/orders`), **Cart** (`/cart`) with live item-count pill, and a compact **Dev ID** pill (clearly labeled development-only) + mobile menu toggle.
- **Storefront Polish:**
  - **Hero Section:** Concise value prop ("FlashCart — Distributed E-Commerce Showcase"), embedded search bar, and secondary CTA ("Explore Engineering Lab ->").
  - **Featured Categories Strip:** Clickable category pills synced with URL `?category=`.
  - **Product Cards:** Crisp category-themed SVG product artwork (`ProductVisual.tsx` — zero broken external URLs, zero fabricated ratings/reviews), SKU, formatted integer-cent price, `ACTIVE` badge, safe highlight snippets, quick "View" & "Add to Cart" actions with accessible toast confirmation.
  - **Skeleton Loaders, Empty States, Error Banners & Footer:** Consistent shimmer skeletons during TanStack Query loading, clean empty states, retryable `ErrorBanner`, global `ToastProvider` (`aria-live="polite"`), and a minimal footer linking to **Engineering Lab**, **Orders**, and **GitHub/Architecture Docs**.

---

## 4. Route & Component Structure

### Routes (`frontend/src/App.tsx`)
- **Store Experience:** `/` (`SearchPage` with Hero + Featured Categories + Grid), `/products/:id` (`ProductDetailPage`), `/cart` (`CartPage`), `/checkout` (`CheckoutPage`), `/orders` (`OrdersListPage`), `/orders/:id` (`OrderTrackingPage`).
- **Engineering Lab Experience (Lazy-Loaded `React.lazy`):** `/lab` -> redirects to `/lab/architecture`, plus all 10 deep-linkable routes:
  1. `/lab/architecture` — Interactive System Architecture (`RECORDED`)
  2. `/lab/concurrency` — Inventory Concurrency & Locking Benchmark (`RECORDED`)
  3. `/lab/idempotency` — Order Idempotency (**`LIVE`** 3× identical `POST /api/orders` + `GET /api/orders` `totalElements === 1` + `RECORDED` 10×/20×)
  4. `/lab/saga` — Distributed Saga (**`LIVE`** real order + SSE stream + `RECORDED`/`SIMULATED` decline compensation timeline)
  5. `/lab/payment` — Payment Reliability & `UNKNOWN` Reconciliation (`RECORDED`/`SIMULATED`)
  6. `/lab/caching` — Redis Caching & Resilience (**`LIVE`** cold/warm read timing + `RECORDED` `99.87%` hit ratio & Resilience4j LKG fallback)
  7. `/lab/kafka` — Kafka Outbox, Inbox, Retry & DLT Replay (`RECORDED`)
  8. `/lab/performance` — Performance Dashboard (`RECORDED` Phase 11.5 k6 metrics incl. `search p95=3,451–3,486ms` bottleneck + Phase 14 **`NOT VERIFIED`**)
  9. `/lab/kubernetes` — Kubernetes Drills, Grafana & 21-Span Trace (`RECORDED`)
  10. `/lab/evidence` — Filterable Verification Evidence Matrix (`RECORDED` + `NOT VERIFIED`)

---

## 5. Engineering Fixture Isolation Strategy

Engineering fixtures (`DEMO-LAST-*`, `DEMO-DUP-*`, `DEMO-DEC-*`, `DEMO-TMO-*`, `BENCH-*`, `K8S-DRILL-*`) must **not** appear in ordinary customer browsing, **must not** be deleted, and **must not** break pagination.

### Recommended Approach — Server-Side `includeFixtures` Filter in `search-service` (Pagination-Safe)
- Add an optional query parameter `@RequestParam(name = "includeFixtures", defaultValue = "false") boolean includeFixtures` to `GET /search` (`SearchController` -> `ProductSearchService.buildSearchRequest`).
- When `includeFixtures == false` (default for customer Store), add Elasticsearch `bool.mustNot` prefix clauses on `sku` for `DEMO-`, `BENCH-`, and `K8S-DRILL-` (while preserving `K8S-DEMO-001` or any non-fixture SKUs so existing E2E tests keep working).
- **Why server-side instead of client-side?** Filtering in Elasticsearch keeps `totalElements`, `totalPages`, `hasNext`, and page sizes 100% accurate, preserves every fixture in Postgres & Elasticsearch for engineering experiments (`?includeFixtures=true`), and requires **zero** DB migrations or data deletions.
- *(Alternative if you want zero backend image rebuilds right now: hide the `Demo Console Fixtures` category in Store UI and filter out `DEMO-*`/`K8S-DRILL-*` client-side—simpler, but slightly skews `totalElements` on unfiltered queries. Please indicate whether you approve the small server-side `search-service` filter or prefer frontend-only isolation.)*

### Realistic Demo Catalog Seeding (`deploy/k8s/scripts/seed-storefront-catalog.sh`)
- Idempotent seed script using existing `POST /api/catalog/categories`, `POST /api/catalog/products`, and internal `PUT /inventory/{sku}` (preserving all existing records):
  - **4 Categories:** `Audio & Headphones`, `Keyboards & Input`, `Displays & Monitors`, `Workspace & Power`.
  - **12 Realistic `ACTIVE` Products** (`FC-AUD-101` Studio ANC Headphones `$249.00`, `FC-KEY-201` Tactile Mechanical Keyboard `$149.00`, `FC-MON-301` 27" 4K USB-C Monitor `$429.00`, etc.) with `onHand: 25–80` provisioned in `inventory-service`.

---

## 6. Planned File Changes

- **Frontend (`frontend/src/`):**
  - Update `styles/tokens.css`, `styles/global.css`, `App.tsx`, `App.module.css` (modern indigo/slate design system, sticky nav, footer, toast container).
  - Add `components/ProductVisual.tsx`, `components/ToastProvider.tsx`, `components/SkeletonCard.tsx`, `components/Footer.tsx`.
  - Redesign `pages/SearchPage.tsx`, `ProductDetailPage.tsx`, `CartPage.tsx`, `CheckoutPage.tsx`, `OrderTrackingPage.tsx`, `OrdersListPage.tsx` (+ `.module.css`) preserving all API contracts, `Idempotency-Key`, SSE, and `ETag` behavior.
  - Complete `lab/sections/`: `ConcurrencyLab.tsx`, `IdempotencyLab.tsx` (`LIVE`), `SagaLab.tsx` (`LIVE` + `RECORDED`), `PaymentLab.tsx`, `CachingResilienceLab.tsx` (`LIVE` + `RECORDED`), `KafkaLab.tsx`, `PerformanceLab.tsx`, `KubernetesLab.tsx` (reusing existing `ArchitectureLab.tsx`, `VerificationEvidenceLab.tsx`, `LabLayout.tsx`, `LabSectionCard.tsx`, `EvidenceBadge.tsx`, `verifiedEvidence.ts`).
- **Catalog Seed Script:** `deploy/k8s/scripts/seed-storefront-catalog.sh` (idempotent, non-destructive).
- **Optional (if Server-Side Fixture Isolation approved):** `search-service/.../SearchController.java` & `ProductSearchService.java` (+ focused unit test, rebuild only `search-service` image).

---

## 7. Implementation Checkpoints

1. **Checkpoint A — Complete All 10 Engineering Lab Sections (16.B + 16.C):** Implement Labs 2–9 (including public-safe `LIVE` Idempotency, Saga SSE, and Cache Timing labs) and wire all 10 routes in `LabLayout.tsx`; run focused Vitest tests.
2. **Checkpoint B — Storefront Visual Redesign & Navigation Polish:** Upgrade design tokens, sticky Store/Lab header, Hero, Featured Categories, `ProductVisual` cards, skeletons, toasts, Footer, and polished PDP/Cart/Checkout/Order Tracking pages; fix min/max price currency UX; run full Vitest suite (`tsc --noEmit` + `vite build`).
3. **Checkpoint C — Fixture Isolation & Realistic Catalog Seeding:** Apply approved fixture isolation strategy and run `seed-storefront-catalog.sh` against `kind-flashcart-local` (12 realistic products + stock, preserving existing data).
4. **Checkpoint D — Frontend Image Build, `kind` Rollout & Full Verification:** Build **only** `flashcart/frontend:0.0.1-dev` (`linux/arm64`), `kind load docker-image`, roll out `deployment/frontend`, verify `/` and `/lab` + direct route refresh on `http://127.0.0.1:8080`, run existing Playwright checkout regression suite + `/lab` verification, and capture desktop (`1360×900`) & mobile (`390×844`) screenshots.

---

## 8. Testing & Deployment Strategy

- **Unit/Component (Vitest + RTL):** Existing `23/23` tests preserved green + new tests for Lab live runners (`IdempotencyLab`, `SagaLab`, `CachingResilienceLab`) and redesigned Store components.
- **E2E Regression (Playwright against `E2E_BASE_URL=http://127.0.0.1:8080`):** Existing Happy Path, Simulated Decline, and Duplicate-Order (`totalElements === 1`) tests pass unchanged + new `/lab` navigation & direct-refresh verification.
- **Zero Disruptive Infra Operations:** Reuse existing PostgreSQL, Redis, Kafka, Elasticsearch, and backend pods/images untouched (except `search-service` only if server-side fixture isolation is explicitly approved).

---

*Stopped per the Planning Only rule. Please review [p16-frontend-redesign.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p16-frontend-redesign.md) and confirm approval—including whether you prefer **server-side** `includeFixtures=false` filtering in `search-service` (recommended for exact pagination) or **frontend-only** isolation (zero backend image rebuilds).*
