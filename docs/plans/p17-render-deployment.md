# Phase 17 — Render Cloud Deployment Plan (`docs/plans/p17-render-deployment.md`)

**Status:** Proposed (Awaiting Approval)  
**Target Platform:** Render (Blueprint `render.yaml`, `linux/amd64`, automatic HTTPS `https://flashcart-frontend.onrender.com` or custom domain `https://flashcart.arya.dev`)  
**Scope:** Planning only — Render pricing & free-tier audit, full 12-component architecture (zero mocked or removed microservices), proposed `render.yaml` Blueprint, Nginx `/api` + SSE proxy adaptation, `linux/amd64` compatibility, security hardening, exact monthly cost breakdown vs. cheaper alternatives, and verification runbook. **No paid resources created, no code pushed, no services deployed, and no application code modified in this step.**

---

## 1. Why Analyze Render vs. Single-Node K3s Before Deploying?

Render offers the **lowest operational friction** (zero VM patching, automatic HTTPS, Git-push deploys, managed Postgres & Key Value, private service mesh out of the box). However, Render bills **per service** rather than per VM:
- **Private Services have no Free Tier** on Render (minimum **$7/mo** Starter per service for 512 MB RAM).
- **Free Postgres databases are automatically deleted after 30 days**, so a permanent deployment requires paid Postgres (min **$6/mo**).
- **Elasticsearch (`961 MiB` measured idle)** requires a **Standard (2 GB RAM, $25/mo)** instance.

Therefore, deploying the **complete, unmocked 12-component FlashCart system** on Render is straightforward architecturally via one `render.yaml` Blueprint, **but costs ~$96.50–$124.50/month**—roughly **8× more expensive** than bin-packing the exact same 12 containers onto a single Hetzner `CAX21` K3s VM (~$12/mo) or Oracle Always Free ARM64 ($0/mo). This plan provides the complete, production-ready Render Blueprint alongside the exact cost comparison so you can make an informed decision before spending anything.

---

## 2. Verified Render Pricing & Free-Tier Limits (2025/2026)

| Render Resource | Free Tier | Free-Tier Catch | Paid Entry Tier | Next Tier |
| :--- | :--- | :--- | :--- | :--- |
| **Workspace Plan** | **Hobby ($0/mo)** | 1 seat, max 25 services, 5 GB egress, 500 build min/mo | **Pro ($25/mo)** (25 GB egress, 1,000 build min) | Scale ($499/mo) |
| **Web Service** (`frontend`) | **$0/mo** (512 MB, ~0.1 CPU) | **Spins down after 15 min idle** (30–60s cold start); 750 hrs/mo | **Starter ($7/mo)** — 512 MB RAM, 0.5 CPU, always-on | Standard ($25/mo, 2 GB, 1 CPU) |
| **Private Service** (7 Spring Boot + Kafka + ES) | **None** | Not available on Free Tier | **Starter ($7/mo)** — 512 MB RAM, 0.5 CPU | **Standard ($25/mo)** — 2 GB RAM, 1 CPU |
| **Render Postgres** | **$0/mo** (256 MB, 1 GB disk) | **Automatically deleted after 30 days**; no backups | **Basic 256MB ($6/mo)** (1 GB disk; extra $0.30/GB) | Basic 1GB ($19/mo) |
| **Render Key Value (Redis)** | **$0/mo** (25 MB, 50 conns) | **No disk persistence** (emptied on restart/maintenance) | **Starter ($10/mo)** (256 MB RAM, persistent) | Standard ($20/mo, 1 GB) |
| **Persistent Disk** | **None** | Requires paid service tier | **$0.25 / GB / month** | — |
| **Architecture** | `linux/amd64` only | ARM64 images are **not** supported natively | `linux/amd64` | `linux/amd64` |

---

## 3. Sizing Every FlashCart Component From Actual Local Measurements

Using our live `kubectl top pods` measurements (2026-12-14) on `kind-flashcart-local`:

| Service | Measured Idle RAM | Render Service Type | Minimum Viable Tier | Comfortable Tier | JVM / Runtime Tuning for Render |
| :--- | ---: | :--- | :--- | :--- | :--- |
| `flashcart-frontend` | `10 MiB` | **Web Service (Public HTTPS)** | Starter ($7) *(or Free $0 w/ sleep)* | Starter ($7) | Nginx + same-origin `/api` proxy + SSE |
| `flashcart-api-gateway` | `248 MiB` | Private Service | Starter 512MB ($7) | Starter 512MB ($7) | `-XX:MaxRAMPercentage=65.0` |
| `flashcart-catalog-service` | `345 MiB` | Private Service | Starter 512MB ($7) | Starter 512MB ($7) | `-XX:MaxRAMPercentage=65.0`, Hikari max `5` |
| `flashcart-search-service` | `239 MiB` | Private Service | Starter 512MB ($7) | Starter 512MB ($7) | `-XX:MaxRAMPercentage=65.0` |
| `flashcart-cart-service` | `226 MiB` | Private Service | Starter 512MB ($7) | Starter 512MB ($7) | `-XX:MaxRAMPercentage=65.0` |
| `flashcart-inventory-service` | `290 MiB` | Private Service | Starter 512MB ($7) | Starter 512MB ($7) | `-XX:MaxRAMPercentage=65.0`, single instance |
| `flashcart-order-service` | `325 MiB` | Private Service | Starter 512MB ($7) | Starter 512MB ($7) | `-XX:MaxRAMPercentage=65.0`, Hikari max `5` |
| `flashcart-payment-service` | `304 MiB` | Private Service | Starter 512MB ($7) | Starter 512MB ($7) | `-XX:MaxRAMPercentage=65.0`, single instance |
| `flashcart-kafka` (KRaft) | `523 MiB` | Private Service + 5 GB Disk | Starter 512MB ($7)* | **Standard 2GB ($25)** | *Tight at 512MB (`-Xmx256m`); Standard strongly recommended |
| `flashcart-elasticsearch` | `961 MiB` | Private Service + 5 GB Disk | **Standard 2GB ($25)** | **Standard 2GB ($25)** | `ES_JAVA_OPTS=-Xms512m -Xmx512m` |
| `flashcart-postgres` (4 DBs) | `77 MiB` | Render Postgres | Basic 256MB ($6) | Basic 256MB ($6) | 4 separate DBs + 4 non-superuser roles |
| `flashcart-redis` | `6 MiB` | Render Key Value | Free 25MB ($0) *(ephemeral)* | Starter 256MB ($10) | Cart TTL + cache + rate-limit buckets |
| Persistent Disks (10 GB total) | — | 5 GB Kafka + 5 GB ES | $2.50 | $2.50 | Mounted at `/var/lib/kafka/data` & `/usr/share/elasticsearch/data` |
| **TOTAL / MONTH** | **`3,554 MiB`** | **12 Components (Complete)** | **$96.50 / mo** *(or $89.50 w/ Free FE)* | **$124.50 / mo** | **Zero microservices removed or mocked** |

### Cheaper Alternatives Comparison (Same 12 Real Components)

| Option | Monthly Cost | Trade-off |
| :--- | ---: | :--- |
| **Oracle Cloud Always Free ARM64 + K3s** ([p17-cloud-deployment.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p17-cloud-deployment.md)) | **~$1.25 / mo** *(domain only)* | Requires OCI capacity retry + K3s self-management; 12–24 GB RAM free |
| **Hetzner Cloud `CAX21` (4 vCPU, 8 GB ARM64) + K3s** | **~$12.50 / mo** | **8× cheaper than Render**; reuses 100% of existing K8s manifests + native ARM64 |
| **Hetzner Cloud `CAX31` (8 vCPU, 16 GB ARM64) + K3s + Grafana** | **~$23.50 / mo** | **5× cheaper than Render**; room for full Prometheus/Grafana/Jaeger |
| **Render Blueprint (Minimum Always-On)** | **$96.50 / mo** | Zero VM maintenance, instant Blueprint deploy, managed Postgres/Redis |
| **Render Blueprint (Comfortable Standard Kafka + Persistent Redis)** | **$124.50 / mo** | Maximum stability on Render with zero memory pressure on Kafka |

---

## 4. Architecture & `linux/amd64` Adaptation

### 4.1 Public Entry Point & Private Service Isolation
- **Only `flashcart-frontend` is a Render `web` service** (receives public HTTPS URL `https://flashcart-frontend.onrender.com` + custom domain `https://flashcart.arya.dev`).
- **All 7 Spring Boot services, Kafka, and Elasticsearch are Render `pserv` (Private Services)** — Render assigns internal-only hostnames (`flashcart-api-gateway:8080`, `flashcart-catalog-service:8081`, etc.) with **zero public internet exposure**.
- **Nginx Reverse Proxy + SSE Compatibility (`frontend/nginx.render.conf.template`):**
  To preserve [frontend/nginx.conf](file:///Users/arya/Desktop/FlashKart/frontend/nginx.conf) untouched for Kubernetes Traefik, Render uses an opt-in Nginx template (`API_GATEWAY_UPSTREAM=flashcart-api-gateway:8080`) that proxies `/api/` over Render's private network with SSE streaming enabled:
  ```nginx
  # SSE live order tracking: disable buffering & timeouts
  location ~ ^/api/orders/[^/]+/events$ {
      proxy_pass http://${API_GATEWAY_UPSTREAM};
      proxy_http_version 1.1;
      proxy_set_header Connection "";
      proxy_set_header Host $host;
      proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
      proxy_set_header X-Forwarded-Proto $scheme;
      proxy_buffering off;
      proxy_cache off;
      proxy_read_timeout 3600s;
      chunked_transfer_encoding on;
  }

  # Standard same-origin /api proxy
  location /api/ {
      proxy_pass http://${API_GATEWAY_UPSTREAM};
      proxy_http_version 1.1;
      proxy_set_header Host $host;
      proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
      proxy_set_header X-Forwarded-Proto $scheme;
      proxy_connect_timeout 5s;
      proxy_read_timeout 30s;
      client_max_body_size 256k;
  }
  ```

### 4.2 `linux/amd64` Compatibility (Preserving Local `arm64`)
- Every base image in our 8 existing Dockerfiles (`eclipse-temurin:21.0.6_7-jdk-jammy`, `eclipse-temurin:21.0.6_7-jre-alpine`, `node:22.14.0-alpine`, `nginxinc/nginx-unprivileged:1.27.4-alpine`, `apache/kafka:3.9.2`, `elasticsearch:8.17.4`) publishes official multi-arch manifests (`linux/arm64` + `linux/amd64`).
- Render builds natively on `linux/amd64` directly from the existing Dockerfiles with **zero breaking changes to local Apple Silicon `arm64` builds**.
- **Build-Minute Optimization:** Hobby includes 500 build minutes/month. To avoid burning build minutes compiling 7 Spring Boot Dockerfiles on Render, we can optionally publish `linux/amd64` images via GitHub Actions to GHCR (`ghcr.io/<owner>/flashcart-<svc>:sha-...`) and reference `image: url:` in `render.yaml`.

### 4.3 Separate Service Databases on Render Postgres
- Render Postgres (`flashcart-postgres`) provisions one managed PostgreSQL 16 instance.
- Before first traffic, run a one-shot bootstrap script (`deploy/render/init-postgres-dbs.sh`) over Render's external TLS connection (`?sslmode=require`) to create the 4 isolated databases (`catalog_db`, `inventory_db`, `order_db`, `payment_db`) and 4 non-superuser roles (`catalog_user`, `inventory_user`, `order_user`, `payment_user`) with separate passwords stored as Render `sync: false` secrets.

### 4.4 Public Security Controls (Aligned with [p17-public-security.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p17-public-security.md))
- `GATEWAY_ALLOW_UNVERIFIED_USER_HEADER: "false"` + `GATEWAY_SESSION_ENABLED: "true"` + `GATEWAY_SESSION_COOKIE_SECURE: "true"` (HMAC-SHA256 `fc_session` `HttpOnly; Secure; SameSite=Lax` cookie, `GATEWAY_SESSION_SIGNING_SECRET` stored with `sync: false`).
- `GATEWAY_ALLOW_PUBLIC_CATALOG_WRITES: "false"` (blocks public `POST/PUT/DELETE /api/catalog/**` with `403`).
- `SIM_GATEWAY_DEFAULT_MODE: "SUCCESS"` (fake payments only; `payment-service` is a Render `pserv` with zero public URL).
- `GATEWAY_CORS_ALLOWED_ORIGINS: "https://flashcart.arya.dev"` and `MANAGEMENT_ENDPOINT_HEALTH_SHOW_DETAILS: "never"`.

---

## 5. Proposed `render.yaml` Blueprint Configuration

*(To be committed at repository root only after approval.)*

```yaml
# FlashCart — Complete 12-Component Render Blueprint (linux/amd64)
# Public entry point: flashcart-frontend (Web Service -> Nginx -> private api-gateway)
# All 7 backend services, Kafka, Elasticsearch, Postgres & Key Value stay strictly private.

databases:
  - name: flashcart-postgres
    plan: basic-256mb
    region: oregon
    postgresMajorVersion: "16"
    databaseName: flashcart_bootstrap
    user: flashcart_admin

services:
  # ── 1. Managed Redis-Compatible Key Value ───────────────────────────────────
  - type: keyvalue
    name: flashcart-redis
    plan: free # Upgrade to 'starter' ($10/mo) for disk persistence
    region: oregon
    maxmemoryPolicy: allkeys-lru
    ipAllowList: [] # Private internal access only

  # ── 2. Private Infrastructure: Kafka (KRaft) & Elasticsearch ────────────────
  - type: pserv
    name: flashcart-kafka
    runtime: image
    image:
      url: docker.io/apache/kafka:3.9.2
    plan: standard # 2 GB RAM ($25/mo); starter ($7/mo) requires tight -Xmx256m
    region: oregon
    disk:
      name: kafka-data
      mountPath: /var/lib/kafka/data
      sizeGB: 5
    envVars:
      - key: KAFKA_NODE_ID
        value: "1"
      - key: KAFKA_PROCESS_ROLES
        value: "broker,controller"
      - key: KAFKA_LISTENERS
        value: "PLAINTEXT://:9092,CONTROLLER://:9093"
      - key: KAFKA_ADVERTISED_LISTENERS
        value: "PLAINTEXT://flashcart-kafka:9092"
      - key: KAFKA_CONTROLLER_LISTENER_NAMES
        value: "CONTROLLER"
      - key: KAFKA_LISTENER_SECURITY_PROTOCOL_MAP
        value: "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT"
      - key: KAFKA_CONTROLLER_QUORUM_VOTERS
        value: "1@localhost:9093"
      - key: KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR
        value: "1"
      - key: KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR
        value: "1"
      - key: KAFKA_TRANSACTION_STATE_LOG_MIN_ISR
        value: "1"
      - key: KAFKA_LOG_DIRS
        value: "/var/lib/kafka/data"
      - key: CLUSTER_ID
        value: "MkU3OEVBNTcwNTJENDM2Qk"

  - type: pserv
    name: flashcart-elasticsearch
    runtime: image
    image:
      url: docker.elastic.co/elasticsearch/elasticsearch:8.17.4
    plan: standard # 2 GB RAM ($25/mo) — required for ES 8.x
    region: oregon
    disk:
      name: es-data
      mountPath: /usr/share/elasticsearch/data
      sizeGB: 5
    envVars:
      - key: discovery.type
        value: "single-node"
      - key: xpack.security.enabled
        value: "false"
      - key: ES_JAVA_OPTS
        value: "-Xms512m -Xmx512m"

  # ── 3. Private Backend Microservices (7 Java 21 Spring Boot Services) ───────
  - type: pserv
    name: flashcart-catalog-service
    runtime: docker
    dockerfilePath: ./catalog-service/Dockerfile
    dockerContext: .
    plan: starter
    region: oregon
    envVars:
      - fromGroup: flashcart-common-env
      - key: SERVER_PORT
        value: "8081"
      - key: CATALOG_DB_URL
        sync: false # jdbc:postgresql://<internal-pg-host>:5432/catalog_db?sslmode=require
      - key: CATALOG_DB_USER
        value: "catalog_user"
      - key: CATALOG_DB_PASSWORD
        sync: false
      - key: CATALOG_INTERNAL_TOKEN
        sync: false

  - type: pserv
    name: flashcart-search-service
    runtime: docker
    dockerfilePath: ./search-service/Dockerfile
    dockerContext: .
    plan: starter
    region: oregon
    envVars:
      - fromGroup: flashcart-common-env
      - key: SERVER_PORT
        value: "8082"
      - key: ELASTICSEARCH_URIS
        value: "http://flashcart-elasticsearch:9200"
      - key: SEARCH_ADMIN_TOKEN
        sync: false

  - type: pserv
    name: flashcart-cart-service
    runtime: docker
    dockerfilePath: ./cart-service/Dockerfile
    dockerContext: .
    plan: starter
    region: oregon
    envVars:
      - fromGroup: flashcart-common-env
      - key: SERVER_PORT
        value: "8083"
      - key: CATALOG_SERVICE_URL
        value: "http://flashcart-catalog-service:8081"

  - type: pserv
    name: flashcart-inventory-service
    runtime: docker
    dockerfilePath: ./inventory-service/Dockerfile
    dockerContext: .
    plan: starter
    region: oregon
    envVars:
      - fromGroup: flashcart-common-env
      - key: SERVER_PORT
        value: "8084"
      - key: INVENTORY_DB_URL
        sync: false # jdbc:postgresql://<internal-pg-host>:5432/inventory_db?sslmode=require
      - key: INVENTORY_DB_USER
        value: "inventory_user"
      - key: INVENTORY_DB_PASSWORD
        sync: false

  - type: pserv
    name: flashcart-order-service
    runtime: docker
    dockerfilePath: ./order-service/Dockerfile
    dockerContext: .
    plan: starter
    region: oregon
    envVars:
      - fromGroup: flashcart-common-env
      - key: SERVER_PORT
        value: "8085"
      - key: CATALOG_SERVICE_URL
        value: "http://flashcart-catalog-service:8081"
      - key: ORDER_DB_URL
        sync: false # jdbc:postgresql://<internal-pg-host>:5432/order_db?sslmode=require
      - key: ORDER_DB_USER
        value: "order_user"
      - key: ORDER_DB_PASSWORD
        sync: false
      - key: ORDER_ADMIN_TOKEN
        sync: false

  - type: pserv
    name: flashcart-payment-service
    runtime: docker
    dockerfilePath: ./payment-service/Dockerfile
    dockerContext: .
    plan: starter
    region: oregon
    envVars:
      - fromGroup: flashcart-common-env
      - key: SERVER_PORT
        value: "8086"
      - key: PAYMENT_DB_URL
        sync: false # jdbc:postgresql://<internal-pg-host>:5432/payment_db?sslmode=require
      - key: PAYMENT_DB_USER
        value: "payment_user"
      - key: PAYMENT_DB_PASSWORD
        sync: false
      - key: SIM_GATEWAY_DEFAULT_MODE
        value: "SUCCESS"
      - key: PAYMENT_SIM_ADMIN_TOKEN
        sync: false

  - type: pserv
    name: flashcart-api-gateway
    runtime: docker
    dockerfilePath: ./api-gateway/Dockerfile
    dockerContext: .
    plan: starter
    region: oregon
    envVars:
      - fromGroup: flashcart-common-env
      - key: SERVER_PORT
        value: "8080"
      - key: CATALOG_SERVICE_URL
        value: "http://flashcart-catalog-service:8081"
      - key: SEARCH_SERVICE_URL
        value: "http://flashcart-search-service:8082"
      - key: CART_SERVICE_URL
        value: "http://flashcart-cart-service:8083"
      - key: ORDER_SERVICE_URL
        value: "http://flashcart-order-service:8085"
      - key: GATEWAY_ALLOW_UNVERIFIED_USER_HEADER
        value: "false"
      - key: GATEWAY_ALLOW_PUBLIC_CATALOG_WRITES
        value: "false"
      - key: GATEWAY_SESSION_ENABLED
        value: "true"
      - key: GATEWAY_SESSION_COOKIE_SECURE
        value: "true"
      - key: GATEWAY_SESSION_SIGNING_SECRET
        sync: false
      - key: GATEWAY_CORS_ALLOWED_ORIGINS
        value: "https://flashcart.arya.dev"

  # ── 4. Public Entry Point: Frontend SPA + Nginx Reverse Proxy ───────────────
  - type: web
    name: flashcart-frontend
    runtime: docker
    dockerfilePath: ./frontend/Dockerfile.render
    dockerContext: ./frontend
    plan: starter # $7/mo always-on (or 'free' $0 with 15-min spin-down)
    region: oregon
    healthCheckPath: /healthz
    envVars:
      - key: API_GATEWAY_UPSTREAM
        value: "flashcart-api-gateway:8080"

envVarGroups:
  - name: flashcart-common-env
    envVars:
      - key: JAVA_TOOL_OPTIONS
        value: "-XX:MaxRAMPercentage=65.0 -XX:+ExitOnOutOfMemoryError"
      - key: SPRING_DATASOURCE_HIKARI_MAXIMUM_POOL_SIZE
        value: "5"
      - key: KAFKA_BOOTSTRAP_SERVERS
        value: "flashcart-kafka:9092"
      - key: REDIS_HOST
        fromService:
          type: keyvalue
          name: flashcart-redis
          property: host
      - key: REDIS_PORT
        fromService:
          type: keyvalue
          name: flashcart-redis
          property: port
      - key: TRACING_ENABLED
        value: "false"
      - key: MANAGEMENT_ENDPOINT_HEALTH_SHOW_DETAILS
        value: "never"
```

---

## 6. Planned File Changes (Upon Approval)

| File | Purpose |
| :--- | :--- |
| `render.yaml` | Complete 12-component Blueprint (as designed in Section 5). |
| `frontend/nginx.render.conf.template` | Render-only Nginx config with same-origin `/api` proxy, SSE streaming (`proxy_buffering off`, `3600s`), and CSP/security headers (leaves `frontend/nginx.conf` untouched for K8s!). |
| `frontend/Dockerfile.render` | Thin Render variant of `frontend/Dockerfile` using `envsubst` to inject `API_GATEWAY_UPSTREAM` at container startup (leaves `frontend/Dockerfile` untouched for K8s!). |
| `deploy/render/init-postgres-dbs.sh` | One-shot idempotent script creating `catalog_db`, `inventory_db`, `order_db`, `payment_db` and 4 dedicated roles on Render Postgres over TLS (`sslmode=require`). |
| `deploy/render/seed-public-catalog.sh` | Seeds realistic storefront SKUs (`FC-AUD-*`, `FC-KEY-*`, `FC-MON-*`, `FC-WRK-*`) without any `DEMO-*` / `BENCH-*` engineering fixtures. |

---

## 7. GitHub Integration, Deployment Steps, Rollback & Public Verification

### Deployment Steps (After Approval & GitHub Repo Initialization)
1. Push repository with `render.yaml` to GitHub (`main`).
2. In Render Dashboard -> **New -> Blueprint** -> connect GitHub repo -> review services -> supply `sync: false` secrets (4 DB passwords, `GATEWAY_SESSION_SIGNING_SECRET`, admin tokens).
3. Wait for `flashcart-postgres` to become Available, run `./deploy/render/init-postgres-dbs.sh` once, then trigger service deploy.
4. Seed realistic catalog via `./deploy/render/seed-public-catalog.sh` and attach custom domain `flashcart.arya.dev` (`CNAME -> flashcart-frontend.onrender.com`, Render provisions Let's Encrypt TLS automatically).

### Rollback
- In Render Dashboard -> Service -> **Events** -> click **Rollback to this deploy** on any previous healthy build (or revert commit on `main` to auto-redeploy via Blueprint sync).

### Public Verification Commands
```bash
PUBLIC_URL="https://flashcart.arya.dev"

# 1. Verify HTTPS, Storefront & Engineering Lab SPA routes
curl -fsSI "$PUBLIC_URL/" | grep -iE 'HTTP/|strict-transport-security|x-frame-options'
for route in "/" "/lab" "/lab/idempotency" "/lab/saga"; do
  curl -s -o /dev/null -w "GET $route -> HTTP %{http_code}\n" "$PUBLIC_URL$route"
done

# 2. Verify signed anonymous session & public APIs
curl -fsS -c /tmp/fc.cookies "$PUBLIC_URL/api/session" | jq .
curl -fsS -b /tmp/fc.cookies "$PUBLIC_URL/api/search?size=5" | jq '.totalElements'

# 3. Verify fail-closed security (all must return 403)
for blocked in "/api/actuator/health" "/api/internal/inventory" "/api/payments" "/api/orders/admin/dlt/replay"; do
  curl -s -o /dev/null -w "GET $blocked -> HTTP %{http_code}\n" "$PUBLIC_URL$blocked"
done
curl -s -o /dev/null -w "POST /api/catalog/products -> HTTP %{http_code}\n" -X POST "$PUBLIC_URL/api/catalog/products" -H 'Content-Type: application/json' -d '{}'
```

---

## 8. Acceptance Criteria

1. `https://flashcart.arya.dev/` and `https://flashcart.arya.dev/lab` serve over valid HTTPS with zero public URLs on `api-gateway`, backend microservices, Kafka, Elasticsearch, Postgres, or Redis.
2. Live Storefront checkout (`Search -> Cart -> POST /api/orders -> Confirmed -> SSE`) and `/lab/idempotency` succeed under Render's same-origin Nginx proxy and signed `fc_session` cookie.
3. Public catalog writes and all admin/internal/payment/actuator paths return `HTTP 403`.
4. Existing local `kind-flashcart-local` deployment, `frontend/Dockerfile`, and `frontend/nginx.conf` remain 100% unchanged.
