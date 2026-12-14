# Phase 17 — Finalized Public Security Hardening Plan (`docs/plans/p17-public-security.md`)

**Status:** Completed & Verified (2026-12-14)  
**Cloud Target Alignment:** Primary **Oracle Cloud Always Free ARM64 (`2 OCPUs / 12 GB RAM`) with single-node K3s** ([p17-cloud-deployment.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p17-cloud-deployment.md)); paid fallback **Hetzner ARM64**; **Render** retained as documented alternative ([p17-render-deployment.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p17-render-deployment.md)).  
**Scope:** Planning only — complete codebase security audit, signed anonymous session & CSRF design, Engineering Lab isolation/rate/concurrency limits, local vs. cloud configuration separation, exact file changes, and automated security test plan. **No application code modified, no cloud resources provisioned, no code pushed.**

---

## 1. Why Public Security Hardening Comes First

Before deploying FlashCart to any public cloud VM, the application edge (`api-gateway` + `frontend` Nginx) must be safe by default for untrusted internet traffic:
- In local development (`application-local.yml`), `GATEWAY_ALLOW_UNVERIFIED_USER_HEADER=true` lets any client pass arbitrary `X-User-Id` headers, and [GatewayRoutesConfig.java](file:///Users/arya/Desktop/FlashKart/api-gateway/src/main/java/com/flashcart/gateway/config/GatewayRoutesConfig.java#L43-L50) routes `POST/PUT/PATCH/DELETE /api/catalog/**` publicly.
- Exposing those settings publicly would allow visitor-to-visitor impersonation, catalog vandalism, and CSRF attacks, while simply turning `allow-unverified-user-header=false` without a replacement would break anonymous storefront checkout and Engineering Lab live demos.

Implementing **server-issued HMAC-SHA256 signed anonymous sessions + CSRF origin validation + public catalog write lockdown + bounded Lab controls** first ensures the same hardened images work identically on Oracle Always Free K3s, Hetzner K3s, or any future deployment—while keeping local `kind-flashcart-local` development 100% intact.

---

## 2. Complete Codebase Security Audit (Verified Before Coding)

| # | Area | Audited Code Location | Current Verified Behavior | Public Risk | Hardening Action |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **A1** | **Catalog Write Endpoints** | [GatewayRoutesConfig.java](file:///Users/arya/Desktop/FlashKart/api-gateway/src/main/java/com/flashcart/gateway/config/GatewayRoutesConfig.java#L42-L50) | `POST/PUT/PATCH/DELETE /api/catalog/**` routed publicly (5 req/s). | **HIGH:** Public visitors can create, reprice, or delete catalog products/categories. | Add `flashcart.gateway.public-demo.allow-catalog-writes` (default `true` in local profile, **`false` in public/cloud**); block with `403 ProblemDetail` in `EdgeAccessControlFilter`. |
| **A2** | **Identity & `X-User-Id` Spoofing** | [EdgeAccessControlFilter.java](file:///Users/arya/Desktop/FlashKart/api-gateway/src/main/java/com/flashcart/gateway/filter/EdgeAccessControlFilter.java#L79-L98), [identity.ts](file:///Users/arya/Desktop/FlashKart/frontend/src/lib/identity.ts) | Local profile trusts client `X-User-Id`; base strips it (breaking anonymous checkout). | **HIGH:** Header spoofing allows reading/mutating another visitor's cart or orders. | Add `AnonymousSessionWebFilter` + `SignedSessionCodec`: unconditionally strip client `X-User-Id`, issue/verify `HttpOnly; Secure; SameSite=Lax` HMAC-SHA256 `fc_session` cookie, inject verified `anon-<16hex>` downstream and into `ATTR_VERIFIED_USER_ID`. |
| **A3** | **CSRF Protection** | [api-gateway/application.yml](file:///Users/arya/Desktop/FlashKart/api-gateway/src/main/resources/application.yml#L25-L48) | `allowCredentials: true` on CORS; no explicit Origin/Fetch-Metadata CSRF guard on cookie-authenticated mutations. | **HIGH (once cookies enabled):** Cross-site form/fetch could submit mutations if `SameSite` is bypassed. | Enforce defense-in-depth CSRF check in `AnonymousSessionWebFilter`: on `POST/PUT/PATCH/DELETE`, reject `Sec-Fetch-Site: cross-site` or mismatched `Origin` with **`403 CSRF_ORIGIN_REJECTED`** (`ProblemDetail`). |
| **A4** | **Admin, Internal, Payment & Path Traversal** | [EdgeAccessControlFilter.java](file:///Users/arya/Desktop/FlashKart/api-gateway/src/main/java/com/flashcart/gateway/filter/EdgeAccessControlFilter.java#L104-L134) | Blocks `/internal`, `/admin`, `/orders/*/timeline`, `/payment(s)`, `/sim-gateway`, `/inventory`, `/api/*/actuator`, `..`; strips `X-Admin-Token` & `X-Internal-Token`. | **LOW (already strong)** — add URL-decoded `%2e%2e` normalization check. | Decode percent-encoded path segments before `matchBlockedCategory(...)` and test `%2e%2e` traversal explicitly. |
| **A5** | **Payment Simulator (Fake Payments Only)** | [payment-service/application.yml](file:///Users/arya/Desktop/FlashKart/payment-service/src/main/resources/application.yml#L48-L65) | Uses internal `http://127.0.0.1:8086/sim-gateway` (`SUCCESS` default); zero real PSP SDK/keys; ClusterIP-only + `PAYMENT_SIM_ADMIN_TOKEN`. | **LOW (already isolated)** | Keep `SIM_GATEWAY_DEFAULT_MODE=SUCCESS`, never route `payment-service` through Ingress, and display "Simulated Payments Only" notice in Checkout. |
| **A6** | **Engineering Lab Workloads** | [IdempotencyLab.tsx](file:///Users/arya/Desktop/FlashKart/frontend/src/lab/sections/IdempotencyLab.tsx), [SagaLab.tsx](file:///Users/arya/Desktop/FlashKart/frontend/src/lab/sections/SagaLab.tsx) | Live labs currently mint throwaway `X-User-Id: lab-*` headers; destructive/load demos are `RECORDED`. | **MEDIUM:** Custom `lab-*` headers will be stripped in public mode; rapid clicking could spam orders. | Run Live Labs under the verified `fc_session` cookie (matching orders by `orderId`/`idempotencyKey`), add client-side cooldown (`5s`) + gateway per-session in-flight concurrency cap (`max 2` concurrent `POST /api/orders` per session) + dedicated SSE rate limit (`5 req/s`, burst `10`). |
| **A7** | **Proxy IP Trust & Request Limits** | [TrustedRateLimitKeyResolver.java](file:///Users/arya/Desktop/FlashKart/api-gateway/src/main/java/com/flashcart/gateway/ratelimit/TrustedRateLimitKeyResolver.java), [application.yml](file:///Users/arya/Desktop/FlashKart/api-gateway/src/main/resources/application.yml) | `trusted-proxies` only checks exact IP match (not CIDR); no explicit header/body size cap. | **MEDIUM:** K3s Traefik pod IP rotates inside pod CIDR; oversized payloads could pressure 512 MiB pods. | Add CIDR-aware `trusted-proxies` matching, `server.forward-headers-strategy: framework`, `max-http-request-header-size: 8KB`, `spring.codec.max-in-memory-size: 256KB`, and Nginx `client_max_body_size 256k`. |
| **A8** | **Secrets & Local vs. Cloud Separation** | [deploy/k8s/base/configmap.yaml](file:///Users/arya/Desktop/FlashKart/deploy/k8s/base/configmap.yaml), [secret.example.yaml](file:///Users/arya/Desktop/FlashKart/deploy/k8s/base/secret.example.yaml) | `health.show-details: always`; `application-local.yml` enables dev pass-through. | **MEDIUM:** Missing fail-closed secret length check for session signing key. | Add `GATEWAY_SESSION_SIGNING_SECRET` (≥32 bytes, **fail-fast startup crash** if missing/short when `session.enabled=true`). Keep `application-local.yml` (`session.enabled=false`, `allow-unverified-user-header=true`, `allow-catalog-writes=true`) strictly separated from cloud/public config (`session.enabled=true`, `allow-unverified-user-header=false`, `allow-catalog-writes=false`). |

---

## 3. Detailed Security Architecture

### 3.1 Server-Issued Signed Anonymous Session (`fc_session`)
- **Codec (`SignedSessionCodec.java`):**
  - Generates `anon-<16-hex>` via `java.security.SecureRandom`.
  - Token format: `<sessionId>.<expiresAtEpochSec>.<base64url(HMAC-SHA256(secret, sessionId + "." + expiresAtEpochSec))>`.
  - Verifies signature using constant-time `MessageDigest.isEqual(...)` and checks `expiresAt > Instant.now().getEpochSecond()`.
  - Constructor enforces `secret.getBytes(UTF_8).length >= 32` when `session.enabled=true` (fail-closed startup).
- **Filter Chain Order (`api-gateway`):**
  1. `RequestIdGlobalFilter` (`HIGHEST_PRECEDENCE`)
  2. `EdgeAccessControlFilter` (`HIGHEST_PRECEDENCE + 10`):
     - Rejects forbidden paths (including URL-decoded `%2e%2e` traversal) and blocks `/api/catalog/**` writes when `allow-catalog-writes=false` (`403 ProblemDetail`).
     - Strips `X-Admin-Token`, `X-Internal-Token`, and (when `allow-unverified-user-header=false`) strips **all** client-supplied `X-User-Id` headers.
  3. `AnonymousSessionWebFilter` (`HIGHEST_PRECEDENCE + 20`, active when `session.enabled=true` and `allow-unverified-user-header=false`):
     - **CSRF Check on `POST/PUT/PATCH/DELETE`:** Rejects `Sec-Fetch-Site: cross-site` or `Origin` not matching allowed origins / request host with `403 CSRF_ORIGIN_REJECTED`.
     - **Cookie Verification / Issuance:** Validates `fc_session`; if absent/invalid/expired, mints a new `anon-*` session and attaches `Set-Cookie: fc_session=<token>; HttpOnly; SameSite=Lax; Path=/api; Max-Age=86400` (+ `Secure` when `cookie-secure=true` or `https` / `X-Forwarded-Proto: https`).
     - **Downstream Propagation:** Sets verified `X-User-Id: <sessionId>` on the mutated downstream request and stores it in `TrustedRateLimitKeyResolver.ATTR_VERIFIED_USER_ID`.
- **Session Introspection (`GET /api/session` in `SessionController.java`):**
  - Returns `{ "userId": "anon-...", "authMode": "ANONYMOUS_SIGNED_COOKIE", "editable": false, "expiresAt": "..." }` when signed sessions are enabled, or `{ "userId": null, "authMode": "LOCAL_DEV", "editable": true, "expiresAt": null }` when `allow-unverified-user-header=true`.
- **Per-Session Order Creation Concurrency Cap:**
  - Lightweight non-blocking in-flight counter on `orders-create` (max `2` concurrent `POST /api/orders` per session key -> `429 TOO_MANY_REQUESTS` with `Retry-After: 1` if exceeded), complementing the Redis token bucket (`2 req/s`, burst `5`, fail-closed).

### 3.2 Frontend Adaptation (Preserving Local Dev & Public UX)
- `frontend/src/api/client.ts` & `frontend/src/api/orderStream.ts`: Always pass `credentials: 'same-origin'` on `fetch` (for API calls and SSE streams). When `authMode === 'ANONYMOUS_SIGNED_COOKIE'`, omit client `X-User-Id` header so the browser relies purely on the `HttpOnly` `fc_session` cookie.
- `frontend/src/App.tsx`: Fetch `GET /api/session` once on boot; in `ANONYMOUS_SIGNED_COOKIE` mode, render a read-only `"Guest Session"` badge (no editable Dev ID input); in `LOCAL_DEV` mode, preserve existing `Dev ID` popover unchanged.
- `frontend/src/lab/sections/IdempotencyLab.tsx` & `SagaLab.tsx`: Use the shared `apiClient` (verified session) in signed-session mode, add a 5-second cooldown between runs, and count matching `orderId`s cleanly.
- `frontend/nginx.conf`: Add `Permissions-Policy: camera=(), microphone=(), geolocation=()` and a tight `Content-Security-Policy` header without breaking inline styles or Vite assets.

---

## 4. Local vs. Cloud Configuration Matrix

| Property / Env Var | Local Dev (`application-local.yml` & `overlays/local`) | Public Cloud (`overlays/cloud` on OCI / Hetzner) |
| :--- | :--- | :--- |
| `GATEWAY_ALLOW_UNVERIFIED_USER_HEADER` | `true` | **`false`** |
| `GATEWAY_SESSION_ENABLED` | `false` | **`true`** |
| `GATEWAY_SESSION_COOKIE_SECURE` | `false` | **`true`** |
| `GATEWAY_SESSION_SIGNING_SECRET` | *(unused)* | **32+ byte random K8s Secret (fail-closed)** |
| `GATEWAY_ALLOW_PUBLIC_CATALOG_WRITES` | `true` | **`false`** |
| `GATEWAY_CORS_ALLOWED_ORIGINS` | `http://localhost:3000,http://127.0.0.1:3000` | **`https://flashcart.arya.dev`** |
| `GATEWAY_RATE_LIMIT_TRUSTED_PROXIES` | `""` | **K3s Traefik pod CIDR (e.g. `10.42.0.0/16`)** |
| `MANAGEMENT_ENDPOINT_HEALTH_SHOW_DETAILS` | `always` | **`never`** |
| `SIM_GATEWAY_DEFAULT_MODE` | `SUCCESS` | **`SUCCESS`** (fake payments only, ClusterIP-only) |

---

## 5. Planned File Changes

1. **Backend (`api-gateway` only — zero changes to `catalog`, `search`, `cart`, `inventory`, `order`, `payment`):**
   - `api-gateway/src/main/java/com/flashcart/gateway/config/GatewayProperties.java`
   - `api-gateway/src/main/java/com/flashcart/gateway/session/SignedSessionCodec.java` *(new)*
   - `api-gateway/src/main/java/com/flashcart/gateway/filter/EdgeAccessControlFilter.java`
   - `api-gateway/src/main/java/com/flashcart/gateway/filter/AnonymousSessionWebFilter.java` *(new)*
   - `api-gateway/src/main/java/com/flashcart/gateway/api/SessionController.java` *(new)*
   - `api-gateway/src/main/java/com/flashcart/gateway/ratelimit/TrustedRateLimitKeyResolver.java`
   - `api-gateway/src/main/java/com/flashcart/gateway/config/GatewayRoutesConfig.java`
   - `api-gateway/src/main/resources/application.yml` & `application-local.yml`
   - `api-gateway/src/test/java/com/flashcart/gateway/PublicSecurityHardeningTest.java` *(new)*
2. **Frontend (`frontend/`):**
   - `frontend/src/api/client.ts`, `frontend/src/api/orderStream.ts`, `frontend/src/api/session.ts` *(new)*
   - `frontend/src/App.tsx`
   - `frontend/src/lab/sections/IdempotencyLab.tsx`, `frontend/src/lab/sections/SagaLab.tsx`
   - `frontend/nginx.conf`
   - `frontend/src/__tests__/session.test.tsx` *(new)*
3. **Kubernetes Secret Template:**
   - `deploy/k8s/base/secret.example.yaml` (add `GATEWAY_SESSION_SIGNING_SECRET: "CHANGE_ME_32_BYTE_RANDOM"`)

---

## 6. Automated Security Verification Plan (Progressive Testing Policy)

1. **Focused `api-gateway` Verification (`./mvnw -pl api-gateway -am verify`):**
   - All existing `api-gateway` routing, CORS, and Redis Testcontainers rate-limit tests remain green.
   - New `PublicSecurityHardeningTest` verifies:
     1. Spoofed `X-User-Id: victim` is stripped and replaced by server-issued `anon-*` session ID.
     2. Valid `fc_session` cookie preserves the exact `anon-*` ID across requests and keys rate limiting on `user:anon-*`.
     3. Tampered signature or expired `fc_session` cookie is rejected and replaced with a fresh `anon-*` session.
     4. `HttpOnly`, `SameSite=Lax`, and `Secure` (under `X-Forwarded-Proto: https` or `cookie-secure=true`) cookie flags are enforced.
     5. CSRF protection rejects `POST /api/orders` with `Sec-Fetch-Site: cross-site` or foreign `Origin: https://evil.example` with `403 CSRF_ORIGIN_REJECTED`.
     6. `POST/PUT/PATCH/DELETE /api/catalog/products` and `/api/catalog/categories` return `403` when `allow-catalog-writes=false`, while `GET` returns `200`.
     7. URL-encoded traversal (`/api/orders/%2e%2e/admin`), `/api/internal/**`, `/api/payments/**`, `/api/sim-gateway/**`, `/api/inventory/**`, `/api/orders/{id}/timeline`, `/api/catalog/actuator/health` all return `403`.
     8. Fail-closed startup validation throws `IllegalStateException` if `session.enabled=true` with a missing or <32-byte signing secret.
     9. CIDR-matched `trusted-proxies` honors `X-Forwarded-For`, while untrusted peer IPs cannot spoof `X-Forwarded-For`.
     10. Concurrent `POST /api/orders` beyond per-session in-flight cap returns `429` with `Retry-After`.
2. **Focused Frontend Verification (`npm --prefix frontend run typecheck && npm --prefix frontend test && npm --prefix frontend run build`):**
   - New `session.test.tsx` verifies `credentials: 'same-origin'`, `GET /api/session` `ANONYMOUS_SIGNED_COOKIE` read-only UI, and omitted `X-User-Id` header.
   - All existing `24/24` Vitest tests remain green.

---

## 7. Acceptance Criteria

1. `./mvnw -pl api-gateway -am verify` passes 100% (existing + all 10 new security test cases).
2. `npm --prefix frontend run typecheck && npm --prefix frontend test && npm --prefix frontend run build` passes 100%.
3. Zero changes to downstream business logic (`catalog`, `search`, `cart`, `inventory`, `order`, `payment`), zero real payment keys, zero secrets committed, and local `kind-flashcart-local` behavior preserved.
