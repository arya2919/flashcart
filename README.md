# FlashCart — Distributed E-Commerce Microservices Platform

[![Java 21](https://img.shields.io/badge/Java-21-ED8B00?style=flat-square&logo=openjdk&logoColor=white)](https://openjdk.org/projects/jdk/21/) [![Spring Boot 3.5](https://img.shields.io/badge/Spring_Boot-3.5-6DB33F?style=flat-square&logo=springboot&logoColor=white)](https://spring.io/projects/spring-boot) [![CI](https://github.com/arya2919/flashcart/actions/workflows/ci.yml/badge.svg)](https://github.com/arya2919/flashcart/actions/workflows/ci.yml) [![License: MIT](https://img.shields.io/badge/License-MIT-blue?style=flat-square)](LICENSE)

FlashCart is a distributed e-commerce backend, React storefront, and interactive **Engineering Lab** built with **Java 21**, **Spring Boot 3.5**, **Spring Cloud Gateway**, **PostgreSQL 16 (database-per-service)**, **Redis 7**, **Apache Kafka 3.9 (KRaft)**, **Elasticsearch 8**, **Resilience4j**, **OpenTelemetry**, **Kubernetes (`kind`)**, and **React 19 + TypeScript**.

> **Live Interactive Preview:** [https://flashcart.embarko.app](https://flashcart.embarko.app) (Storefront) · [https://flashcart.embarko.app/lab](https://flashcart.embarko.app/lab) (Engineering Lab)  
> *Scope note: The Embarko link hosts the compiled React 19 Storefront & Engineering Lab backed by a lightweight single-process Node.js preview API (implementing the same signed sessions, idempotency, ETag `304`, and SSE contracts). The full 7-microservice Java 21 + PostgreSQL + Redis + Kafka + Elasticsearch cluster runs locally via Docker/Kubernetes (`make kind-up`), and all benchmark numbers below were measured against that real local stack.*

---

## Table of Contents

1. [Live Preview & Screenshots](#live-preview--screenshots)
2. [Why I Built FlashCart & Problem Statement](#why-i-built-flashcart--problem-statement)
3. [Project Objectives & Scope](#project-objectives--scope)
4. [Requirements Gathering, Analysis & Prioritization](#requirements-gathering-analysis--prioritization)
5. [Functional & Non-Functional Requirements (Targets vs. Measured)](#functional--non-functional-requirements-targets-vs-measured)
6. [System Architecture & Service Responsibilities](#system-architecture--service-responsibilities)
7. [Checkout Saga & Compensation Sequence](#checkout-saga--compensation-sequence)
8. [Engineering Problems, Solutions, Alternatives & Code Links](#engineering-problems-solutions-alternatives--code-links)
9. [Architectural Trade-offs & Known Limitations](#architectural-trade-offs--known-limitations)
10. [Verified Benchmarks, Consistency Audits & Test Evidence](#verified-benchmarks-consistency-audits--test-evidence)
11. [Local Setup & Public Deployment](#local-setup--public-deployment)
12. [What I Learned (Including Authentic AI-Assisted Engineering)](#what-i-learned-including-authentic-ai-assisted-engineering)
13. [Documentation Index](#documentation-index)

---

## Live Preview & Screenshots

| Storefront (`/`) — Desktop (`1440×900`) | Engineering Lab (`/lab`) — Desktop (`1440×900`) |
| :---: | :---: |
| ![FlashCart Storefront](docs/images/p16-after-store-desktop.png) | ![FlashCart Engineering Lab](docs/images/p16-after-lab-desktop.png) |

| LIVE 3× Order Idempotency (`/lab/idempotency`) | Live SSE Order Tracking (`/orders/{id}`) |
| :---: | :---: |
| ![Live Idempotency Lab](docs/images/p16-after-lab-idempotency.png) | ![Live SSE Tracking](docs/images/p15-tracking-confirmed.png) |

The **Engineering Lab (`/lab`)** gives technical interviewers an interactive topology map of all 7 microservices, live bounded experiments (3× duplicate checkout idempotency, live SSE Saga checkout, Redis cache read timing), source-code references, and strictly labeled `LIVE`, `RECORDED`, `SIMULATED`, and `NOT VERIFIED` evidence.

---

## Why I Built FlashCart & Problem Statement

Most portfolio e-commerce apps are single-database CRUD monoliths where checkout is one `INSERT` and concurrency, partial failures, and retries are ignored. In real distributed systems, checkout spans independent data stores (catalog, cart, inventory, orders, payments) where **network timeouts, duplicate client retries, concurrent flash-sale contention, and service crashes** cause overselling, double charges, and stuck orders.

**Problem Statement:** Design and build a multi-service e-commerce backend that enforces strict **database-per-service isolation** without distributed two-phase commit (2PC), guarantees **zero overselling** and **zero duplicate financial charges** under concurrent retries and partial failures, remains observable end-to-end, and proves every invariant with automated integration tests, k6 load benchmarks, and cross-service SQL consistency audits.

---

## Project Objectives & Scope

### In Scope
- 7 isolated Java 21 / Spring Boot 3.5 microservices + React 19 / TypeScript storefront & Engineering Lab.
- Strict database-per-service isolation across 4 PostgreSQL databases (`catalog_db`, `inventory_db`, `order_db`, `payment_db`), Redis, Kafka, and Elasticsearch.
- Durable Saga orchestration with transactional inbox/outbox, reverse compensation, and `UNKNOWN` payment reconciliation.
- Edge resilience: Redis token-bucket rate limiting, Resilience4j circuit breakers/bulkheads, single-flight caching, and stale-price read fallback.
- Real-time order tracking (`Last-Event-ID` SSE + ETag `304` polling fallback), OpenTelemetry distributed tracing, Prometheus/Grafana metrics, and Kubernetes (`kind`) deployment with self-healing drills.
- Public edge security hardening: gateway-issued HMAC-SHA256 `HttpOnly` anonymous sessions, CSRF origin checks, and public catalog write lockdown.

### Explicitly Out of Scope
- Real credit-card processing or live PSP integration (payments use an internal HTTP simulator `sim-gateway` with zero real payment keys).
- Full OIDC/OAuth2 user registration & multi-tenant IAM (local dev uses `X-User-Id`; public cloud mode uses signed anonymous guest cookies).
- Multi-region production AWS deployment (designed in [docs/plans/p17-cloud-deployment.md](docs/plans/p17-cloud-deployment.md) and `deploy/k8s/overlays/aws/`, not provisioned to avoid recurring cloud bills).

---

## Requirements Gathering, Analysis & Prioritization

Because FlashCart is a self-directed distributed-systems engineering project (not a commercial product with external customer interviews), requirements were derived systematically from **domain failure-mode analysis** and classic e-commerce backend invariants:

1. **Failure-Mode Decomposition:** Enumerated every failure boundary in checkout (duplicate client clicks, concurrent last-item purchases, Kafka broker outages, DB-vs-Kafka dual-write crashes, 2-second payment gateway timeouts, inventory reservation expiry during payment, and downstream catalog outages).
2. **MoSCoW Prioritization (Phased Execution):**
   - **P0 — Core Correctness & Data Integrity:** Database-per-service isolation, Flyway migrations, conditional SQL inventory locks, user-scoped `Idempotency-Key`, transactional outbox/inbox, orchestrated Saga + compensation, and `UNKNOWN` payment reconciliation.
   - **P1 — Performance, Resilience & Observability:** Elasticsearch search + zero-downtime alias reindex, Redis single-flight caching, gateway token-bucket rate limiting, Resilience4j circuit breakers/bulkheads, Prometheus/Grafana, OpenTelemetry tracing, k6 load benchmarks, and 8-rule SQL consistency audit.
   - **P2 — Operability, UX & Public Readiness:** Multi-stage `linux/arm64` containers, Kubernetes (`kind`) manifests + 4 self-healing drills, React storefront + SSE order tracking + Engineering Lab, and public edge security hardening.

---

## Functional & Non-Functional Requirements (Targets vs. Measured)

### Functional Requirements
- **Catalog & Search:** Create/read products and categories (`catalog-service`); index catalog changes asynchronously into Elasticsearch for full-text, faceted, paginated search with XSS-safe highlights (`search-service`).
- **Cart:** Per-user Redis cart with authoritative product metadata, currency-grouped subtotals, optimistic UI updates, and stale-price fallback on catalog outage (`cart-service`).
- **Checkout & Order Lifecycle:** Idempotent `POST /api/orders` (`202 Accepted` for new orders, `200 OK` replay for identical `Idempotency-Key`, `409` on payload mismatch), durable Saga execution (`ReserveInventory → ChargePayment → ConfirmInventory → ConfirmOrder`), automatic compensation on decline/expiry, ETag `304` status endpoint, and `Last-Event-ID` SSE stream (`order-service`).
- **Operations & Security:** Protected DLT replay (`order-service`), fail-closed admin/internal route blocking (`api-gateway`), signed `HttpOnly` anonymous sessions + CSRF origin checks for public deployments.

### Non-Functional Requirements — Design Targets vs. Actual Local Measurements

*All measurements were captured on a single Apple M4 host (`16 GB` RAM, Docker Desktop `7.75 GiB` limit, `k6 v2.4.0` on same host). See [docs/benchmarks/results.md](docs/benchmarks/results.md) for raw artifacts.*

| Requirement | Design Target | Actual Measured Result (Local) | Status |
| :--- | :--- | :--- | :--- |
| **Inventory Invariant** | `0` oversells (`0 <= reserved <= on_hand`) | **`0` oversells** across `1,000` competing orders (`hot01` + `hot02`); **`8/8` SQL audit PASS** | **MET** |
| **Checkout Completion** | 100% terminal Saga completion, `0` stuck orders | **`2,640 / 2,640` Confirmed** (`7.91 confirmed/s`), `18 ms p95` HTTP `POST /orders`, `10.06 s p95` async E2E Saga | **MET** |
| **Cart Cache Efficiency** | High hit ratio with stampede protection | **`99.87%`** post-checkout (`5,272` hits / `7` misses); `12 ms p95` `cart_add` | **MET** |
| **Spike Load Shedding** | Shed excess traffic with `429`, `0%` 5xx | **`1,542.45 req/s`** (`131,246` reqs), **`101,715` `429`s**, **`0.00%` 5xx** | **MET** |
| **Search Browse Latency** | `search p95 < 500 ms` at 200 VUs | **`3,451 ms` (`brw01`) / `3,486 ms` (`brw02`, 1.19% timeouts)** on single-node 512 MB ES heap | **MISSED** *(diagnosed #1 bottleneck; Redis search cache proposed)* |
| **Poison-Message DLT** | Route poison messages to DLT in `< 5 s` | Verified `< 5 s` with confirmed broker ack before offset commit | **MET** |
| **K8s Self-Healing** | Zero lost accepted orders during recovery | **`4/4` `kind` drills PASS** (pod kill, inventory scale-to-0, bad-image rollback, HPA `1→3→1`) | **MET** |
| **Chaos Recovery (Phase 14)** | Kill services mid-load & verify recovery | Not yet executed | **PENDING** |

---

## System Architecture & Service Responsibilities

```mermaid
flowchart LR
    Client["Browser / Mobile"] --> Ingress["Traefik v3 Ingress (80/443)"]
    Ingress -->|"/"| Frontend["frontend (React 19 SPA / Nginx)"]
    Ingress -->|"/api/**"| Gateway["api-gateway (8080, Redis Rate Limit)"]

    Gateway --> Catalog["catalog-service (8081)"]
    Gateway --> Search["search-service (8082)"]
    Gateway --> Cart["cart-service (8083)"]
    Gateway --> Order["order-service (8085, Saga + SSE)"]

    Catalog --> PG1[("catalog_db")]
    Catalog -->|Outbox| Kafka[["Apache Kafka 3.9 (KRaft)"]]
    Kafka --> Search
    Search --> ES[("Elasticsearch 8.17")]

    Cart --> Redis[("Redis 7.4")]
    Cart -->|Resilience4j + LKG| Catalog

    Order --> PG3[("order_db")]
    Order <-->|Saga Commands & Replies| Kafka
    Kafka <--> Inventory["inventory-service (8084)"]
    Kafka <--> Payment["payment-service (8086)"]
    Inventory --> PG2[("inventory_db")]
    Payment --> PG4[("payment_db")]
```

| Service | Port | Owned Datastore | Responsibility |
| :--- | :--- | :--- | :--- |
| `frontend` | `8080` (`/`) | None (static SPA) | React 19 + TypeScript + Vite Storefront (`/`) & Engineering Lab (`/lab`) served by non-root `nginx-unprivileged`. |
| `api-gateway` | `8080` (`/api`) | Redis (shared buckets) | Reactive Spring Cloud Gateway: routing, Redis Lua token-bucket rate limiting, signed `fc_session` cookies, CSRF checks, `X-Request-Id`, SSE streaming (`9091` internal mgmt). |
| `catalog-service` | `8081` | `catalog_db` (Postgres) | Authoritative products/categories, Flyway migrations, transactional outbox publishing `catalog.product.v1`. |
| `search-service` | `8082` | Elasticsearch `8.17` | Full-text & faceted product search, idempotent Kafka indexing, XSS-safe highlights, zero-downtime alias reindex. |
| `cart-service` | `8083` | `redis` (7.4) | Per-user shopping cart with single-flight product cache, 10 s negative caching, and Resilience4j LKG stale fallback. |
| `inventory-service` | `8084` | `inventory_db` (Postgres) | Internal-only stock levels, atomic conditional `UPDATE` reservations, DB check constraints, scheduled 15-minute expiry. |
| `order-service` | `8085` | `order_db` (Postgres) | Durable Saga orchestrator, user-scoped idempotency, watchdog timeout recovery, ETag `304` tracking, `Last-Event-ID` SSE, protected DLT replay. |
| `payment-service` | `8086` | `payment_db` (Postgres) | Internal-only payment ledger, idempotent charge/refund processing, `UNKNOWN` reconciliation, `sim-gateway` simulator. |

---

## Checkout Saga & Compensation Sequence

```mermaid
sequenceDiagram
    actor User
    participant GW as api-gateway
    participant Ord as order-service (order_db)
    participant K as Kafka
    participant Inv as inventory-service (inventory_db)
    participant Pay as payment-service (payment_db)

    User->>GW: POST /api/orders (Idempotency-Key)
    GW->>Ord: Forward with verified X-User-Id
    Ord->>Ord: Atomic TX: order + saga_state + idempotency + outbox(ReserveInventory)
    Ord-->>User: 202 Accepted (OrderResponse)

    Ord->>K: ReserveInventory command
    K->>Inv: Consume (atomic inbox + conditional UPDATE stock_item)
    Inv->>K: InventoryReserved reply

    K->>Ord: Advance Saga -> CHARGING_PAYMENT
    Ord->>K: ChargePayment command
    K->>Pay: Consume (durable state -> external sim-gateway outside TX)

    alt Payment Succeeded
        Pay->>K: PaymentCharged reply
        Ord->>K: ConfirmInventory command
        K->>Inv: Deduct on_hand & reserved -> InventoryConfirmed
        Ord->>Ord: Mark CONFIRMED + emit SSE event
    else Payment Declined
        Pay->>K: PaymentDeclined reply
        Ord->>Ord: Enter COMPENSATING
        Ord->>K: ReleaseInventory command
        K->>Inv: Restore available stock -> InventoryReleased
        Ord->>Ord: Mark CANCELLED + emit SSE event
    end
```

---

## Engineering Problems, Solutions, Alternatives & Code Links

| Engineering Problem | Selected Approach | Alternatives Considered & Rejected | Implementation & Test Links |
| :--- | :--- | :--- | :--- |
| **1. Flash-Sale Overselling** | Atomic conditional SQL `UPDATE stock_item SET reserved = reserved + ? WHERE sku = ? AND on_hand - reserved >= ?` + DB `CHECK` constraints (`2,397.1 ops/s`, `0` retries). | **Pessimistic `SELECT FOR UPDATE`** (longer lock holds); **JPA `@Version` optimistic locking** (benchmarked `2,020.3 ops/s` with `373` retry failures under 500-way contention). | [InventoryJdbcRepository.java](inventory-service/src/main/java/com/flashcart/inventory/repository/InventoryJdbcRepository.java#L76-L85) · [InventoryConcurrencyIntegrationTest.java](inventory-service/src/test/java/com/flashcart/inventory/InventoryConcurrencyIntegrationTest.java) · [InventoryLockingBenchmarkTest.java](inventory-service/src/test/java/com/flashcart/inventory/benchmark/InventoryLockingBenchmarkTest.java) |
| **2. Distributed Checkout Without 2PC** | Orchestrated Saga in `order-service` with durable `saga_state`, transactional inbox/outbox (`SKIP LOCKED`), watchdog deadlines, and reverse compensation. | **Distributed 2PC / XA** (blocks across services, unavailable in Kafka); **Choreography** (harder to track global state, deadlines, and compensation order). | [SagaOrchestrator.java](order-service/src/main/java/com/flashcart/order/saga/SagaOrchestrator.java#L46) · [SagaOrchestratorIntegrationTest.java](order-service/src/test/java/com/flashcart/order/SagaOrchestratorIntegrationTest.java) · [SagaFailureRecoveryIntegrationTest.java](order-service/src/test/java/com/flashcart/order/SagaFailureRecoveryIntegrationTest.java) |
| **3. Duplicate Checkouts & Payment Timeouts** | User-scoped `Idempotency-Key` persisted atomically with order (`200` replay / `409` conflict); `payment-service` never holds DB TX during HTTP calls and reconciles `UNKNOWN` states asynchronously. | **Client-only button disabling** (fails on network timeouts/refreshes); **treating timeout as immediate failure** (causes double charges if gateway actually captured). | [OrderService.java](order-service/src/main/java/com/flashcart/order/service/OrderService.java#L92) · [PaymentService.java](payment-service/src/main/java/com/flashcart/payment/service/PaymentService.java#L60-L64) · [PaymentReconciliationService.java](payment-service/src/main/java/com/flashcart/payment/service/PaymentReconciliationService.java#L72-L122) · [OrderApiIntegrationTest.java](order-service/src/test/java/com/flashcart/order/OrderApiIntegrationTest.java) · [PaymentProcessingIntegrationTest.java](payment-service/src/test/java/com/flashcart/payment/PaymentProcessingIntegrationTest.java) |
| **4. Cache Stampedes & Catalog Outages** | Redis cache-aside with `CompletableFuture` single-flight coalescing (`99.87%` hit ratio), 10 s negative caching for `404`s, and Resilience4j circuit breaker + bounded LKG (`stale: true`) fallback for cart reads only. | **Direct sync HTTP calls on every cart read** (amplifies catalog load); **using cached prices at checkout** (rejected—checkout always validates authoritative prices). | [CatalogProductCache.java](cart-service/src/main/java/com/flashcart/cart/catalog/CatalogProductCache.java#L29-L89) · [CatalogProductCacheWireMockIntegrationTest.java](cart-service/src/test/java/com/flashcart/cart/CatalogProductCacheWireMockIntegrationTest.java) · [CartResilienceIntegrationTest.java](cart-service/src/test/java/com/flashcart/cart/CartResilienceIntegrationTest.java) |
| **5. Traffic Spikes & Edge Security** | Atomic Redis Lua token-bucket rate limiter (fail-closed on `POST /orders`, fail-open on reads), HMAC-SHA256 signed `HttpOnly` anonymous sessions, CSRF Origin/Fetch-Metadata checks, and public catalog write lockdown. | **In-memory rate limiting** (breaks across gateway replicas); **raw client `X-User-Id` on public internet** (allows user spoofing). | [RateLimitingGatewayFilterFactory.java](api-gateway/src/main/java/com/flashcart/gateway/ratelimit/RateLimitingGatewayFilterFactory.java#L36-L120) · [AnonymousSessionWebFilter.java](api-gateway/src/main/java/com/flashcart/gateway/filter/AnonymousSessionWebFilter.java) · [PublicSecurityHardeningTest.java](api-gateway/src/test/java/com/flashcart/gateway/PublicSecurityHardeningTest.java) · [RateLimitingIntegrationTest.java](api-gateway/src/test/java/com/flashcart/gateway/RateLimitingIntegrationTest.java) |
| **6. Real-Time Order Updates** | Fetch-based SSE with monotonic DB-backed `Last-Event-ID` replay + bounded ETag `304` polling fallback and per-user/global emitter caps. | **WebSockets** (unnecessary bidirectional complexity for one-way status updates); **unbounded polling** (wastes bandwidth/DB reads). | [OrderSseIntegrationTest.java](order-service/src/test/java/com/flashcart/order/OrderSseIntegrationTest.java) · [OrderTrackingIntegrationTest.java](order-service/src/test/java/com/flashcart/order/OrderTrackingIntegrationTest.java) · [orderStream.ts](frontend/src/api/orderStream.ts) |

---

## Architectural Trade-offs & Known Limitations

1. **Eventual Consistency & Async Latency:** Avoiding 2PC yields high HTTP responsiveness (`order_create p95 = 18 ms`) and fault isolation, at the cost of asynchronous Saga completion (`p50 = 6.04 s / p95 = 10.06 s` at 100 VUs with `1 s` outbox polling across 4 hops).
2. **#1 Measured Bottleneck (`search-service` under 200 VUs):** Uncached Elasticsearch `multi_match` + `fuzziness: AUTO` + `highlight` queries on a single `512 MB`-heap container hit `3,451 ms p95` (`brw01`), missing the `500 ms` SLO. Proposed next optimization (not yet implemented): short-TTL (15–30 s) Redis search cache with single-flight coalescing + fuzzy fallback only on zero exact hits.
3. **Single-Replica Constraints on Local/Single-Node K8s:** `inventory-service`, `payment-service`, `catalog-service`, `search-service`, and `cart-service` run single-instance in `overlays/local` to keep scheduled workers/SSE registries simple without distributed locks; `api-gateway` and `order-service` scale horizontally via HPA.
4. **Local Single-Broker Kafka & Ephemeral Dev Identity:** Local Kafka uses `replication.factor=1` (production requires RF=3, `min.insync.replicas=2`). Local `overlays/local` uses `X-User-Id` pass-through; public deployments must enable `GATEWAY_SESSION_ENABLED=true`, `GATEWAY_ALLOW_UNVERIFIED_USER_HEADER=false`, and `GATEWAY_ALLOW_PUBLIC_CATALOG_WRITES=false`.

---

## Verified Benchmarks, Consistency Audits & Test Evidence

| Verification Suite | Scope | Actual Measured Result | Artifact / Test |
| :--- | :--- | :--- | :--- |
| **k6 Browse (`brw01` / `brw02`)** | 200 VUs, 2m45s | `product_detail p95 = 73–86 ms`; `search p95 = 3,451–3,486 ms` (**FAIL** — #1 bottleneck) | [docs/benchmarks/results.md](docs/benchmarks/results.md#L28-L29) |
| **k6 Checkout (`chk01`)** | 10→100 VUs, 5m30s | **`2,640 / 2,640` Confirmed** (`7.91/s`), `order_create p95 = 18 ms`, `0.00%` errors | [docs/benchmarks/results.md](docs/benchmarks/results.md#L30) |
| **k6 Hot Item (`hot01` / `hot02`)** | 2× 500 orders vs. 100 units | **`100` Confirmed / `0` oversold** in both runs (`hot02`: 8 bulkhead `503`s); **`8/8` SQL audit PASS** | [docs/benchmarks/results.md](docs/benchmarks/results.md#L31-L32) |
| **k6 Spike (`spk01`)** | 10→300 VUs in 10 s | **`1,542.45 req/s`**, `101,715` `429`s, **`0.00%` 5xx**, `99.87%` cart cache hit ratio | [docs/benchmarks/results.md](docs/benchmarks/results.md#L33) |
| **Gateway Security & Rate-Limit Tests** | `api-gateway` (`18` tests) | **18/18 PASS** (`PublicSecurityHardeningTest` 8/8 + existing 10/10 incl. Testcontainers Redis) | [PublicSecurityHardeningTest.java](api-gateway/src/test/java/com/flashcart/gateway/PublicSecurityHardeningTest.java) |
| **Frontend Unit & E2E Tests** | Vitest + Playwright on `kind` | **26/26 Vitest PASS** (`10` files); **3/3 Playwright E2E PASS** (Happy Path, Decline, Double Submit) | [checkout-tracking.spec.ts](frontend/e2e/checkout-tracking.spec.ts) |
| **Kubernetes Self-Healing Drills** | `kind-flashcart-local` | **4/4 PASS** (pod kill, inventory scale-to-0, bad-image rollback, HPA `1→3→1`) | [docs/k8s-drills.md](docs/k8s-drills.md) |

---

## Local Setup & Public Deployment

### Prerequisites
- Docker Desktop / OrbStack (`linux/arm64`, ≥6 GB RAM recommended), Java 21 (Eclipse Temurin), Node 22+, `kubectl`, `kind`, `jq`.
- Copy `.env.example` to `.env` before starting infrastructure:
  ```bash
  cp .env.example .env
  ```

### Run the Complete Stack on Local Kubernetes (`kind-flashcart-local`)

```bash
# 1. Build verified linux/arm64 backend & frontend images
make images IMAGE_TAG=0.0.1-dev
make frontend-image IMAGE_TAG=0.16.1-redesign

# 2. Boot dedicated kind cluster, install Traefik v3 & Metrics Server, load images & deploy
make kind-up IMAGE_TAG=0.0.1-dev

# 3. Seed realistic storefront catalog & inventory, then verify pods, HPA, isolation & E2E flow
./deploy/k8s/scripts/seed-storefront-catalog.sh
make k8s-verify

# 4. Open Storefront & Engineering Lab
open http://127.0.0.1:8080/
open http://127.0.0.1:8080/lab
```

### Run Focused Verification Tests

```bash
# Gateway public security hardening suite
./mvnw -pl api-gateway test -Dtest=PublicSecurityHardeningTest -B

# Backend module verification (example: order-service with Testcontainers Postgres & Kafka)
./mvnw -pl order-service -am verify -B

# Frontend TypeScript check, Vitest tests & production build
npm --prefix frontend run typecheck && npm --prefix frontend test && npm --prefix frontend run build

# Playwright E2E regression against running kind cluster
E2E_BASE_URL=http://127.0.0.1:8080 npm --prefix frontend run test:e2e -- --grep '1\.|3\.'
```

### Public Cloud Deployment & Security Notice

> **Security Warning:** `deploy/k8s/overlays/local` enables development-only `X-User-Id` pass-through (`GATEWAY_ALLOW_UNVERIFIED_USER_HEADER=true`) and public catalog writes for local testing. **Never expose `overlays/local` directly on the public internet.**

Approved architecture plans for permanent public deployment (preferring **Oracle Cloud Always Free ARM64 `2 OCPUs / 12 GB RAM` + single-node K3s**, with **Hetzner ARM64** as paid fallback and **Render** documented as an alternative):
- **Cloud Architecture & Cost Analysis:** [docs/plans/p17-cloud-deployment.md](docs/plans/p17-cloud-deployment.md)
- **Public Demo Security Hardening (Implemented):** [docs/plans/p17-public-security.md](docs/plans/p17-public-security.md)
- **GHCR CI/CD Publishing Plan:** [docs/plans/p17-container-registry.md](docs/plans/p17-container-registry.md)
- **Render Blueprint Alternative (Not Provisioned):** [docs/plans/p17-render-deployment.md](docs/plans/p17-render-deployment.md)

---

## What I Learned (Including Authentic AI-Assisted Engineering)

1. **Correctness Invariants Must Live in the Database, Not Just Java Code:** Moving stock bounds (`0 <= reserved <= on_hand`) into PostgreSQL `CHECK` constraints + atomic conditional `UPDATE`s eliminated overselling under 500-way contention far more cleanly than application-level locking.
2. **Real Measurements Expose Surprises That Unit Tests Hide:** All unit tests were green, yet running k6 at 200 VUs immediately exposed uncached Elasticsearch fuzzy+highlight queries (`3.45 s p95`) as the #1 bottleneck and showed how `1 s` outbox polling compounds across 4 Saga hops (`10.06 s p95` E2E vs. `18 ms` HTTP).
3. **Visual & End-to-End Verification Catch Silent Contract Drift:** Runtime Zod validation + live screenshot inspection caught a missing optional field (`slug`) in `CategorySchema` and mobile CSS grid overflow that compilation and mocked unit tests missed.
4. **Authentic AI-Assisted Development:** I used AI coding assistants to accelerate boilerplate, Testcontainers scaffolding, and documentation drafts while owning the architectural decisions, concurrency/Saga invariants, failure-mode reviews, benchmark execution, and root-cause debugging. Every claim in this repository is backed by runnable code, automated tests, and raw benchmark artifacts that I can walk through line by line.

---

## Documentation Index

- **Local Setup & Docker Compose:** [docs/local-setup.md](docs/local-setup.md)
- **Storefront & Frontend Architecture:** [docs/frontend.md](docs/frontend.md)
- **Engineering Demo Console (Local Interview Showcase):** [docs/demo-console.md](docs/demo-console.md)
- **Containerization (`arm64` Multi-Stage Dockerfiles):** [docs/containerization.md](docs/containerization.md)
- **Kubernetes Deployment & Self-Healing Drills:** [docs/kubernetes.md](docs/kubernetes.md) · [docs/k8s-drills.md](docs/k8s-drills.md)
- **Distributed Systems Deep Dives:** [docs/saga-failure-matrix.md](docs/saga-failure-matrix.md) · [docs/kafka-design.md](docs/kafka-design.md) · [docs/resilience.md](docs/resilience.md) · [docs/metrics.md](docs/metrics.md) · [docs/search-queries.md](docs/search-queries.md)
- **Benchmarks & Consistency Audits:** [docs/benchmarks/results.md](docs/benchmarks/results.md) · [docs/benchmarks/inventory-locking.md](docs/benchmarks/inventory-locking.md) · [tools/audit/consistency.sql](tools/audit/consistency.sql)

---

## License

This project is licensed under the MIT License — see the [LICENSE](LICENSE) file for details.
