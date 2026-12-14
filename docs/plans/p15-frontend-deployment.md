# Phase 15.5 — Frontend Containerization & `kind` Deployment Plan (`docs/plans/p15-frontend-deployment.md`)

**Status:** Completed (2026-12-14)  
**Depends On:** Verified `frontend/` application & Playwright E2E suite ([p15-checkout-tracking.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p15-checkout-tracking.md)) and existing `kind-flashcart-local` cluster ([kubernetes.md](file:///Users/arya/Desktop/FlashKart/docs/kubernetes.md))  
**Scope:** Containerize `frontend/`, deploy to the existing `flashcart-local` `kind` cluster behind Traefik Ingress (`/` -> `frontend`, `/api` -> `api-gateway`), reuse all 7 existing backend images and infra, verify via Playwright directly against `http://127.0.0.1:8080`, and document local-demo auth limitations + screenshots. No public deployment or AWS provisioning.

---

## 1. Files to Create / Update

### Frontend Container (`frontend/`)
- `frontend/.dockerignore` — Excludes `node_modules`, `dist`, `test-results`, `playwright-report`, `.env*`, and test artifacts.
- `frontend/nginx.conf` — Non-root Nginx server on port `8080`:
  - `GET /healthz` -> `200 ok` (`access_log off`) for Kubernetes probes & `HEALTHCHECK`.
  - `/assets/` -> `Cache-Control: public, max-age=31536000, immutable` (content-hashed Vite bundles).
  - `/` & SPA routes -> `try_files $uri $uri/ /index.html;` with `Cache-Control: no-cache, no-store, must-revalidate` so direct navigation and browser refreshes (`/cart`, `/checkout`, `/orders/:id`) always work.
  - Security headers: `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, `Referrer-Policy: strict-origin-when-cross-origin`.
- `frontend/Dockerfile` — Multi-stage `linux/arm64` build:
  - Stage 1 (`node:22.14.0-alpine`): `npm ci` + `VITE_API_BASE_URL="" npm run build` (relative `/api` URLs, zero embedded secrets).
  - Stage 2 (`nginxinc/nginx-unprivileged:1.27.4-alpine`): copies `nginx.conf` and `dist/`, runs as non-root `USER 101`, exposes `8080`, includes `HEALTHCHECK`.

### Kubernetes Manifests (`deploy/k8s/`)
- `deploy/k8s/base/frontend.yaml` — `Deployment` + `ClusterIP` Service (`frontend:8080`), `runAsNonRoot: true`, `runAsUser: 101`, `readOnlyRootFilesystem: true` + `emptyDir` mounts (`/tmp`, `/var/cache/nginx`), `capabilities.drop: [ALL]`, `RuntimeDefault` seccomp, `requests: 25m/32Mi`, `limits: 200m/128Mi`, `startupProbe`/`readinessProbe`/`livenessProbe` on `/healthz`, `preStop: sleep 5`.
- `deploy/k8s/base/kustomization.yaml` — Adds `frontend.yaml`.
- `deploy/k8s/base/network-policy.yaml` — Adds `allow-ingress-to-frontend` on TCP `8080`.
- `deploy/k8s/overlays/local/replicas-rolling-patch.yaml` — Sets `frontend` `replicas: 1`, `imagePullPolicy: Never`, `maxUnavailable: 1 / maxSurge: 0`.
- `deploy/k8s/overlays/local/ingress.yaml` — Traefik Ingress splits traffic cleanly on port `80` (`127.0.0.1:8080`):
  - `path: /api` (`Prefix`) -> `api-gateway:8080` (preserves all existing backend routes, SSE streaming, and internal endpoint isolation)
  - `path: /` (`Prefix`) -> `frontend:8080`
- `deploy/k8s/overlays/aws/` (`replicas-rolling-patch.yaml`, `pdb.yaml`, `ingress.yaml`) — Adds `frontend` (`replicas: 2`, `IfNotPresent`, PDB, `/api` + `/` ALB path split).
- `Makefile` & `deploy/k8s/scripts/load-images.sh` — Add `frontend-image` target and include `frontend` in image loading while reusing all 7 existing backend images untouched.

### Docs & Screenshots
- `docs/images/` — Save verified live-cluster screenshots (`checkout-search.png`, `checkout-cart.png`, `checkout-confirm.png`, `checkout-tracking-confirmed.png`, `checkout-tracking-cancelled.png`).
- `docs/frontend.md` — Document frontend architecture, local/Kubernetes deployment, screenshots, and explicit **local-demo `X-User-Id` authentication limitations** (no real auth/JWT, `GATEWAY_ALLOW_UNVERIFIED_USER_HEADER=true` restricted strictly to local dev).

---

## 2. Acceptance Verification Plan (Against Real `kind-flashcart-local` Ingress)

1. Build `flashcart/frontend:0.0.1-dev` (`linux/arm64`), verify architecture, image size, and non-root UID `101`.
2. Load **only** `flashcart/frontend:0.0.1-dev` into `flashcart-local` (reusing existing backend images/infra) and apply `deploy/k8s/overlays/local`.
3. Validate all 3 Kustomize overlays (`local`, `scaling`, `aws`) render cleanly.
4. Verify through Traefik Ingress (`http://127.0.0.1:8080`):
   - `GET /` -> `200` (`text/html`)
   - `GET /orders/direct-refresh-check` -> `200` SPA `index.html`
   - `GET /assets/<bundle>.js` -> `Cache-Control: public, max-age=31536000, immutable`
   - `GET /api/search?q=Headphones` -> `200` JSON from `api-gateway`
   - Internal endpoints (`/actuator/prometheus`, `/api/inventory/*`, `/api/payment/*`, `/api/orders/*/timeline`) remain blocked (`404`/`403`).
5. Run Playwright E2E directly against `E2E_BASE_URL=http://127.0.0.1:8080` (with `webServer` bypassed via `E2E_BASE_URL`) verifying **Happy Path**, **Protected Simulated Decline**, and **Double Submission / Duplicate-Order Count (`totalElements === 1`)**, and capture screenshots under `docs/images/`.

---

*Awaiting explicit user approval before building the frontend container image and updating `deploy/k8s/`.*
