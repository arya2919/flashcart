# FlashCart Storefront Frontend (`docs/frontend.md`)

A lightweight React 19 + TypeScript + Vite 6 + TanStack Query v5 + React Router v7 + CSS Modules storefront consuming the FlashCart API Gateway via relative `/api` URLs.

---

## 1. Container & Kubernetes Deployment

- **Image:** `flashcart/frontend:0.0.1-dev` (`linux/arm64`, **`76.1 MB`**, non-root `USER 101`, `nginxinc/nginx-unprivileged:1.27.4-alpine`, `HEALTHCHECK` on `/healthz`, zero embedded secrets).
- **Build & Deploy:**
  ```bash
  make frontend-image IMAGE_TAG=0.0.1-dev
  kind load docker-image --name flashcart-local flashcart/frontend:0.0.1-dev
  kubectl apply -k deploy/k8s/overlays/local
  ```
- **Ingress Routing (`http://127.0.0.1:8080`):**
  - `/api` (`Prefix`) -> `api-gateway:8080` (preserves rate limiting, unbuffered SSE streaming, and internal endpoint isolation)
  - `/` (`Prefix`) -> `frontend:8080` (SPA fallback `try_files $uri $uri/ /index.html;` with `no-cache` on HTML and `public, max-age=31536000, immutable` on content-hashed `/assets/`)
- **Measured Pod Footprint (`kubectl top pods -n flashcart -l app=frontend`):** **`1m` CPU, `9Mi` RAM** (`requests: 25m/32Mi`, `limits: 200m/128Mi`, `readOnlyRootFilesystem: true`).

---

## 2. Verified Live-Cluster Screenshots (`http://127.0.0.1:8080`)

| Search & Safe Highlights | Product Detail & Add to Cart |
| :---: | :---: |
| ![Search](images/p15-search.png) | ![PDP](images/p15-pdp.png) |

| Shopping Cart | Checkout (Persistent Idempotency-Key) |
| :---: | :---: |
| ![Cart](images/p15-cart.png) | ![Checkout](images/p15-checkout.png) |

| Live SSE Order Tracking (`Confirmed`) | Simulated Decline (`Cancelled`) |
| :---: | :---: |
| ![Confirmed](images/p15-tracking-confirmed.png) | ![Cancelled](images/p15-tracking-cancelled.png) |

---

## 3. Local-Demo Authentication Limitations

- **Development-Only `X-User-Id` Identity:** FlashCart's local storefront generates a random `dev-user-<short-uuid>` stored in browser `localStorage` and sends it via `X-User-Id`. This works **strictly** because `deploy/k8s/overlays/local` sets `GATEWAY_ALLOW_UNVERIFIED_USER_HEADER=true`.
- **Not Suitable for Public Exposure:** `X-User-Id` is a client-supplied header without cryptographic verification. In `deploy/k8s/base/` and `deploy/k8s/overlays/aws/`, `GATEWAY_ALLOW_UNVERIFIED_USER_HEADER` is fail-closed (`false`), requiring real OIDC/JWT authentication at the edge before any public or cloud deployment.
- **Multi-Replica Live SSE Caveat:** `order-service` REST, Saga orchestration, `Last-Event-ID` replay, and `ETag` polling are multi-replica safe, while live SSE push (`OrderSseRegistry`) is pod-local (`replicas: 1` in `local`; Redis Pub/Sub live push is a future upgrade).
