# Phase 16 — FlashCart Store + Engineering Lab Plan (`docs/plans/p16-engineering-lab.md`)

**Status:** Proposed (Awaiting Approval)  
**Scope:** Planning only — extend `frontend/` into two cleanly separated experiences (**Store `/`** and **Engineering Lab `/lab`**) with top-level navigation links, preserving existing storefront and backend behavior untouched. No code, dependency installation, Maven execution, or image builds in this step.

---

## 1. Existing Artifact & API Audit (Reused — Zero Duplication)

| Asset / Endpoint | Verified Availability | How Engineering Lab Reuses It |
| :--- | :--- | :--- |
| Public Gateway `/api/search`, `/api/catalog/**`, `/api/cart/**`, `/api/orders`, `/api/orders/{id}/status`, `/api/orders/{id}/events` | Live at `http://127.0.0.1:8080/api` (rate-limited: reads `20/s` burst `40`, cart `10/s` burst `20`, orders `2/s` burst `5`) | Drives **LIVE** safe experiments in Lab 3 (Order Idempotency), Lab 4 (Live Saga SSE Happy Path), and Lab 6 (Live Cart/Catalog Read Timing) |
| `docs/benchmarks/inventory-locking.md` (2026-12-11) | Verified PostgreSQL Testcontainers benchmark (`Conditional UPDATE` `2,397 ops/s` vs. `Pessimistic` `2,111` vs. `Optimistic` `2,020` w/ `373` retries) | **RECORDED** evidence for Lab 2 |
| `docs/benchmarks/results.md` (2026-12-13) + `tools/load/results/` | Verified k6 runs (`chk01`: `2,640/2,640` @ `7.91/s`, `order_create p95=18ms`; `brw01/02`: `search p95=3,451–3,486ms` bottleneck; `hot01/02`: `100` confirmed / `0` oversold; `spk01`: `101,715` `429`s, `0.00%` `5xx`) | **RECORDED** evidence for Lab 2, Lab 6, Lab 8 |
| `docs/saga-failure-matrix.md`, `docs/kafka-design.md`, `docs/resilience.md`, `docs/metrics.md` | Verified architecture & test evidence | **RECORDED** evidence for Lab 4, Lab 5, Lab 6, Lab 7, Lab 10 |
| `docs/kubernetes.md`, `docs/k8s-drills.md` (2026-12-14) | Verified `kind-flashcart-local` deployment (`12/12` pods, `4` self-healing drills, `8/8` consistency audit PASS) | **RECORDED** evidence for Lab 9 |
| `docs/demo-console.md` (2026-12-14) | Verified live `DEMO-*` runs (`DEMO-LAST` `1/14`, `DEMO-DUP` `1×202 + 9×200`, `DEMO-DEC` `stockRestored=true`, `DEMO-TMO` `UNKNOWN -> Confirmed`, `8/8` audit PASS) | **RECORDED** evidence for Lab 2, Lab 3, Lab 4, Lab 5 |
| `infra/grafana/dashboards/01..05*.json` & Phase 11.2 trace `fdbd11c02be32df8b774488a9b34d9c3` | Verified dashboards & 21-span distributed trace across 5 services | Sanitized visual summaries in Lab 9 |
| Phase 14 Failure-Recovery Benchmarks | Pending (not yet executed) | Explicitly labeled **`NOT VERIFIED`** in Lab 8 & Lab 10 |

---

## 2. Security & Evidence Honesty Architecture

### Strict Security Boundaries (Public-Safe by Default)
1. **Zero Admin Exposure:** `/lab` NEVER calls `/orders/{id}/timeline`, `/sim-gateway/admin/mode`, `/inventory/*`, `/actuator/prometheus`, PostgreSQL, or Kubernetes APIs. No admin tokens, DB credentials, or private logs are ever bundled into `frontend/`.
2. **Bounded Public-Safe Live Experiments:**
   - **Lab 3 (Idempotency):** Fires a bounded **3-request** identical `POST /api/orders` sequence/burst using one `Idempotency-Key` and an isolated `lab-idem-<ts>` dev user ID (stays well inside the `2/s, burst 5` gateway limit), then queries `GET /api/orders` to prove `totalElements === 1`.
   - **Lab 4 (Saga Happy Path):** Submits **1** real order via `POST /api/orders` (isolated `lab-saga-<ts>` user) and streams real-time SSE frames (`GET /api/orders/{id}/events`) with actual timestamps and `eventSeq`.
   - **Lab 6 (Cache Read Timing):** Performs bounded sequential `GET /api/catalog/products/{id}` / `GET /api/cart` reads showing live client-observed response times alongside recorded server-side cache hit ratios.
   - All live lab buttons enforce client-side cooldowns (`5s`) and disabled in-flight guards to prevent accidental rate-limit flooding.
3. **Destructive / Admin-Gated Experiments Use `RECORDED` Evidence:** Payment decline (`DECLINE`), timeout (`CHARGE_BEFORE_TIMEOUT`), 200-thread last-item races, pod deletions, and k6 load spikes are presented as **RECORDED** verified executions with exact timestamps, order IDs, SKUs, and reproducible CLI commands (never exposing chaos toggles publicly).
4. **Honest Identity Disclosure:** A clear notice states that `X-User-Id` is a **local development demo identity** (`GATEWAY_ALLOW_UNVERIFIED_USER_HEADER=true` in `overlays/local` only; fail-closed `false` in `overlays/aws`).

### Mandatory Evidence Badge Taxonomy
Every metric, experiment, and claim across `/lab` displays one of four color-coded badges:
- **`LIVE`** — Executed in real time against the running FlashCart gateway in this browser session.
- **`RECORDED`** — Captured from an actual executed test, benchmark, drill, or audit run (with date + artifact link).
- **`SIMULATED`** — Uses the isolated `sim-gateway` development payment profile (never real financial rails).
- **`NOT VERIFIED`** — Planned or pending measurement (e.g., Phase 14 recovery benchmarks).

---

## 3. Navigation & UI Structure

### Top-Level Header Update (`frontend/src/App.tsx`)
- Preserve existing Store routes (`/`, `/products/:id`, `/cart`, `/checkout`, `/orders`, `/orders/:id`) with zero behavioral changes.
- Add clear primary mode links in the header: **Store** (`/`) and **Engineering Lab** (`/lab`), keeping Cart badge + Dev Identity badge visible in Store mode.
- **Lazy Loading (`React.lazy`):** Load `EngineeringLabLayout` and section views on demand so `/lab` adds **zero** initial JS bundle weight to the customer Store (`/`).

### Engineering Lab Layout (`frontend/src/lab/`)
- Left sidebar (desktop) / collapsible horizontal tabs (mobile) for all **10 sections** (`/lab` defaults to `/lab/architecture`, with deep-linkable `/lab/:sectionId` routes).
- Consistent **`LabSectionCard`** template enforcing all 7 required blocks per lab:
  1. **Engineering Problem**
  2. **Implemented Solution**
  3. **Interactive Demo (`LIVE`) or Verified Execution (`RECORDED` / `SIMULATED`)**
  4. **Actual Results & Business Invariants**
  5. **Relevant Java / SQL Implementation Snippet** (excerpted from actual repo files with file path reference)
  6. **Automated Test Evidence** (exact test class/file + verified pass counts)
  7. **Engineering Trade-offs & Interview Explanation**

---

## 4. The 10 Engineering Lab Sections

| # | Route | Evidence Mode | Core Showcase Content |
| :--- | :--- | :--- | :--- |
| **1** | `/lab/architecture` | `RECORDED` | Interactive SVG system diagram (click any of the 7 services, 4 datastores, Kafka, Gateway, Frontend, or `kind`/EKS layer to inspect port, DB ownership, communication channels, and tech rationale). |
| **2** | `/lab/concurrency` | `RECORDED` | Last-item (`Stock 1 vs. 200` × 20 = `1/199`, `DEMO-LAST-MXN1Q48W` `15 -> 1/14, 0 oversold`), Hot Item (`500 -> 100/400`), Conditional `UPDATE` vs. Pessimistic vs. Optimistic (`2,397` vs. `2,111` vs. `2,020 ops/s`, `373` retries), real SQL `UPDATE stock_item ... WHERE on_hand - reserved >= :qty`, and `8/8` consistency audit. |
| **3** | `/lab/idempotency` | **`LIVE`** + `RECORDED` | **Live button:** fires 3 identical `POST /api/orders` with one `Idempotency-Key` -> shows `1 × 202` + `2 × 200` replay, matching `orderId`, and `GET /api/orders` `totalElements === 1`. Paired with recorded `10×` concurrent burst (`DEMO-DUP-MXN1Q9XE`: `1×202 + 9×200`, `1` unit deducted) & `20`-thread order test. |
| **4** | `/lab/saga` | **`LIVE`** + `RECORDED` / `SIMULATED` | **Live button:** creates 1 real order and renders live SSE lifecycle (`Placed -> Processing -> Confirmed`) with timestamps & `eventSeq`. Paired with recorded `DEMO-DEC-MXN1QE3J` compensation timeline (`INVENTORY_RESERVED -> PAYMENT_PENDING -> COMPENSATING -> CANCELLED`, `ReleaseInventory`, `stockRestored=true`) & `docs/saga-failure-matrix.md`. |
| **5** | `/lab/payment` | `RECORDED` / `SIMULATED` | Gateway `2s` timeout -> `UNKNOWN` (never `DECLINED`) -> scheduled reconciliation -> `CAPTURED -> CONFIRMED` (`DEMO-TMO-MXN1QGWP`, `45.88s`), `50` concurrent charges -> `1` financial op, stable `gateway_idempotency_key`, no DB lock held during HTTP call. |
| **6** | `/lab/caching` | **`LIVE`** + `RECORDED` | **Live button:** runs cold vs. warm public product/cart read timing. Paired with recorded `99.87%` (5m) / `99.98%` (cumulative) hit ratio, single-flight coalescing (`1` catalog call under concurrent misses), `10s` negative caching for `404` only, Resilience4j circuit breaker (`50%`, `20` calls, `10s` open), bulkhead (`25`), and `stale: true` LKG fallback (`docs/resilience.md`). |
| **7** | `/lab/kafka` | `RECORDED` | `outbox-starter` (`FOR UPDATE SKIP LOCKED`), `messaging-starter` (`acks=all`, idempotence, `1s/2s/4s` retries, `<5s` poison DLT routing, post-commit ack), inbox deduplication, protected DLT replay audit, and `10x` scaling/ordering trade-offs (`docs/kafka-design.md`). |
| **8** | `/lab/performance` | `RECORDED` + `NOT VERIFIED` | Real Phase 11.5 k6 metrics: `7.91 confirmed/s` (`2,640/2,640`), `order_create p95=18ms`, `product_detail p95=73–86ms`, **`search p95=3,451–3,486ms` (retained FAIL & #1 bottleneck)**, `99.87%` cache hit ratio, `101,715` `429`s (`0.00%` `5xx`), `0` inventory discrepancies. Phase 14 failure-recovery explicitly badged **`NOT VERIFIED`**. |
| **9** | `/lab/kubernetes` | `RECORDED` | `kind-flashcart-local` deployment (`12/12` pods, `4%` CPU / `61%` RAM), all 4 self-healing drills (pod kill `20/20`, `inventory=0` recovery `5/5`, invalid image `20/20` + `0s` rollback, HPA `1 -> 3 -> 1` @ `93.85 req/s`), sanitized Grafana dashboard overview, and 21-span Jaeger trace (`fdbd11c02be32df8b774488a9b34d9c3`). |
| **10** | `/lab/evidence` | `RECORDED` + `NOT VERIFIED` | Filterable verification matrix linking every claim to exact Java/TS/SQL file paths, automated test classes, benchmark reports, execution dates, and reproducible CLI commands. |

---

## 5. Planned File Changes (`frontend/` Only — Zero Backend Changes)

```text
frontend/src/
├── App.tsx & App.module.css               # Add Store (/) & Engineering Lab (/lab) nav links + lazy /lab/* route
└── lab/
    ├── types.ts                           # EvidenceMode ('LIVE' | 'RECORDED' | 'SIMULATED' | 'NOT VERIFIED'), LabSectionDef
    ├── data/
    │   └── verifiedEvidence.ts            # Single source of truth for recorded metrics, code excerpts, test refs & dates
    ├── components/
    │   ├── EvidenceBadge.tsx (+ .module.css)
    │   ├── LabLayout.tsx (+ .module.css)  # Sidebar/tabs navigation, security/identity disclaimer banner
    │   ├── LabSectionCard.tsx (+ .module.css) # Standard 7-part engineering layout + code block viewer
    │   └── ArchitectureDiagram.tsx (+ .module.css) # Interactive clickable SVG topology
    └── sections/
        ├── ArchitectureLab.tsx
        ├── ConcurrencyLab.tsx
        ├── IdempotencyLab.tsx             # LIVE 3x identical POST /api/orders + GET /api/orders count check
        ├── SagaLab.tsx                    # LIVE POST /api/orders + SSE stream + RECORDED decline compensation
        ├── PaymentLab.tsx
        ├── CachingResilienceLab.tsx       # LIVE read timing + RECORDED cache/Resilience4j evidence
        ├── KafkaLab.tsx
        ├── PerformanceLab.tsx
        ├── KubernetesLab.tsx
        └── VerificationEvidenceLab.tsx
```

---

## 6. Phase-Wise Implementation Roadmap

1. **Phase 16.A — Shell, Navigation & Architecture/Evidence Labs:**
   - Add Store / Engineering Lab navigation in `App.tsx` (lazy-loaded `/lab/*`).
   - Build `EvidenceBadge`, `LabLayout`, `LabSectionCard`, `verifiedEvidence.ts`, **Lab 1 (Interactive Architecture)**, and **Lab 10 (Verification Evidence Matrix)**.
2. **Phase 16.B — Public-Safe Live Experiments:**
   - Implement **Lab 3 (Live Order Idempotency)**, **Lab 4 (Live Saga SSE + Recorded Compensation)**, and **Lab 6 (Live Cache Read Timing + Recorded Resilience)** reusing `GatewayApiClient` and `orderStream.ts` with cooldowns and error/empty/loading states.
3. **Phase 16.C — Deep-Dive Recorded Evidence Labs:**
   - Implement **Lab 2 (Inventory Concurrency)**, **Lab 5 (Payment Reliability)**, **Lab 7 (Kafka Reliability)**, **Lab 8 (Performance Dashboard)**, and **Lab 9 (Kubernetes & Observability)**.
4. **Phase 16.D — Verification & `kind` Deployment:**
   - Add Vitest + RTL tests for `LabLayout`, `EvidenceBadge`, `ArchitectureLab`, `IdempotencyLab`, and `VerificationEvidenceLab`.
   - Extend Playwright E2E to verify `/lab` navigation, Live Idempotency Lab (`totalElements === 1`), Live Saga Lab (`Confirmed`), and Store (`/`) regression.
   - Rebuild only `flashcart/frontend:0.0.1-dev`, roll out to `kind-flashcart-local`, verify `http://127.0.0.1:8080/lab`, and update `README.md`.

---

## 7. Acceptance Criteria

1. **Store (`/`) Preserved:** All existing storefront Vitest (`21/21`) and Playwright E2E tests continue passing unchanged.
2. **All 10 Lab Sections Accessible:** `/lab` and `/lab/:section` render responsively with loading, empty, and error states, and every section includes all 7 required blocks (problem, solution, demo/evidence, results/invariants, Java/SQL excerpt, test evidence, trade-offs/interview pitch).
3. **Strict Honesty & Security:** Every metric/experiment is explicitly badged (`LIVE` / `RECORDED` / `SIMULATED` / `NOT VERIFIED`), missed targets (`search p95`) and unverified items (Phase 14 recovery) are surfaced honestly, and zero admin endpoints or secrets are exposed in `frontend/`.
4. **Live Verification on `kind`:** `http://127.0.0.1:8080/lab` loads via Traefik Ingress, direct refresh on `/lab/saga` returns `200`, and live Idempotency & Saga labs execute cleanly against the running cluster.

---

*Stopped per the Planning Only rule. Please review [p16-engineering-lab.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p16-engineering-lab.md) and confirm approval (or any adjustments) before we begin Phase 16.A implementation.*
