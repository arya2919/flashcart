# Phase 17 — Permanent Public Cloud Deployment Plan (`docs/plans/p17-cloud-deployment.md`)

**Status:** Proposed (Awaiting Approval)  
**Target Public URL:** `https://flashcart.arya.dev` *(subject to domain ownership verification)*  
**Scope:** Planning only — architecture, cloud provider comparison, resource sizing from actual measurements, K3s vs. Compose decision, GHCR image publishing, `deploy/k8s/overlays/cloud/` design, security/TLS/backup design, CI/CD, cost controls, and acceptance criteria. **No paid resources created, no deployments executed, and no application code modified.**

---

## 1. Why This Architecture?

Deploying a 7-microservice Java 21 + React + PostgreSQL + Redis + Kafka + Elasticsearch platform to managed cloud services (AWS EKS + RDS + ElastiCache + MSK + OpenSearch) costs **$350–$600+/month**—unrealistic for a permanent personal portfolio. Conversely, stripping out Kafka or Elasticsearch to fit a tiny 1 GB PaaS dyno would destroy the distributed systems architecture recruiters are inspecting.

The engineering sweet spot is **one ARM64 cloud VM running single-node K3s**:
- Preserves **100% of our existing `linux/arm64` Dockerfiles and `deploy/k8s/base/` + `deploy/k8s/infra/` manifests** (zero rewrite, identical architecture to `kind-flashcart-local`).
- Fits the entire verified 12-pod stack inside an **8–12 GB ARM64 VM** for **$0/month (OCI)** or **~$12/month (Hetzner CAX21)**.
- Keeps all administrative endpoints, databases, Kafka, payment simulation controls, and observability dashboards strictly private while exposing only `https://flashcart.arya.dev` over TLS.

---

## 2. Cloud Provider Comparison (Verified Current Pricing & Limits)

| Dimension | Oracle Cloud (OCI) Always Free ARM64 (`VM.Standard.A1.Flex`) | Hetzner Cloud ARM64 (`CAX21` / `CAX31`, Ampere Altra) | AWS EC2 Graviton (`t4g.large` / `t4g.xlarge`, `us-east-1`) |
| :--- | :--- | :--- | :--- |
| **Compute & RAM** | **Free-Tier-only account:** **2 OCPUs / 12 GB RAM** *(reduced from legacy 4/24)*<br>**PAYG-upgraded account:** up to **4 OCPUs / 24 GB RAM** within Always Free pool | **`CAX21`:** 4 vCPU / 8 GB RAM<br>**`CAX31`:** 8 vCPU / 16 GB RAM | **`t4g.large`:** 2 vCPU / 8 GiB RAM<br>**`t4g.xlarge`:** 4 vCPU / 16 GiB RAM |
| **Storage** | 200 GB Block Volume (Always Free) + 20 GB Object Storage | **`CAX21`:** 80 GB NVMe<br>**`CAX31`:** 160 GB NVMe | EBS `gp3` billed separately (~$0.08/GB-mo = ~$6.40/mo for 80 GB) |
| **Outbound Traffic** | 10 TB/month Always Free | 20 TB/month included | 100 GB free, then $0.09/GB; public IPv4 billed $3.65/mo |
| **Verified Monthly Cost** | **$0.00 / mo** *(if strictly within Always Free limits)* | **`CAX21`:** **€10.49–€10.99 / mo** (~$11.50–$12/mo net)<br>**`CAX31`:** **€20.99–€21.49 / mo** (~$23/mo net) | **`t4g.large`:** **$49.06** compute + ~$10 EBS/IPv4 = **~$59–$62/mo**<br>**`t4g.xlarge`:** **$98.11** compute + ~$10 = **~$108–$112/mo** |
| **Free-Tier Eligibility** | Permanent Always Free (home region only) | No permanent free tier | `t4g.large`/`xlarge` **not** Free Tier eligible (Free Tier is `t2.micro`/`t3.micro` only for 12 months) |
| **Provisioning & Availability Risk** | **High on Free Tier:** frequent `"Out of host capacity"` errors in popular regions + **7-day idle VM reclamation** (<20% CPU/RAM/network) | **Very Low:** instant provisioning, 99.9% SLA, zero idle reclamation | **Very Low:** instant provisioning, global regions |
| **ARM64 Compatibility** | Native `linux/arm64` (matches local images) | Native `linux/arm64` (matches local images) | Native `linux/arm64` (matches local images) |

### Provider Recommendation (Approved Architecture Priority)

1. **Primary Target (Zero-Cost Permanent Portfolio): Oracle Cloud Always Free ARM64 (`VM.Standard.A1.Flex`, 2 OCPUs / 12 GB RAM, 200 GB Block Volume, 10 TB egress, $0/month)**.
   - *Why:* 12 GB RAM fits all 12 FlashCart pods (`3,554 MiB` measured idle) + K3s control plane (`~950 MiB`) + optional Prometheus/Grafana (`~550 MiB`) with >6 GB headroom at **$0/month** (+ ~$1.25/mo domain).
   - *Operational guardrails:* Retry provisioning across availability domains if `"Out of host capacity"` occurs; enforce OCI Budget Alert ($1/mo) and Compartment Quotas; our continuous ~30% baseline RAM footprint (`~4.5 GiB / 12 GB`) naturally stays above OCI's 20% memory idle-reclamation threshold.
2. **Paid Fallback (Instant Provisioning, Zero Reclamation Risk): Hetzner Cloud ARM64 (`CAX21` 4 vCPU / 8 GB ~€10.99/mo, or `CAX31` 8 vCPU / 16 GB ~€21.49/mo)**.
3. **Documented Alternatives (Not Provisioning):** Render Blueprint ([p17-render-deployment.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p17-render-deployment.md), ~$96.50–$124.50/mo) and AWS EKS/EC2 ([deploy/k8s/overlays/aws/](file:///Users/arya/Desktop/FlashKart/deploy/k8s/overlays/aws), ~$60–$110+/mo).

---

## 3. Resource Budget (Derived from Actual Local Measurements)

Measured live on `kind-flashcart-local` (`kubectl top pods`, 2026-12-14, all 12 pods healthy after full E2E Saga):

| Component | Actual Idle CPU | Actual Idle RAM | Cloud Request (CPU / RAM) | Cloud Limit (CPU / RAM) | Notes |
| :--- | ---: | ---: | :--- | :--- | :--- |
| `frontend` (Nginx) | `1m` | `10 MiB` | `50m` / `32 MiB` | `200m` / `128 MiB` | Static SPA + gzip |
| `api-gateway` | `3m` | `248 MiB` | `150m` / `300 MiB` | `500m` / `512 MiB` | WebFlux, Redis rate limiter |
| `catalog-service` | `3m` | `345 MiB` | `100m` / `384 MiB` | `500m` / `576 MiB` | Postgres + Redis cache |
| `search-service` | `4m` | `239 MiB` | `100m` / `300 MiB` | `500m` / `512 MiB` | Elasticsearch + Kafka |
| `cart-service` | `4m` | `226 MiB` | `100m` / `288 MiB` | `400m` / `448 MiB` | Redis + Catalog client |
| `inventory-service` | `5m` | `290 MiB` | `100m` / `352 MiB` | `500m` / `512 MiB` | Single-replica lock safety |
| `order-service` | `5m` | `325 MiB` | `150m` / `384 MiB` | `600m` / `576 MiB` | Saga orchestrator + SSE |
| `payment-service` | `7m` | `304 MiB` | `100m` / `352 MiB` | `500m` / `512 MiB` | Single-replica reconciliation |
| `postgres-0` (4 DBs) | `8m` | `77 MiB` | `150m` / `256 MiB` | `500m` / `512 MiB` | Isolated schemas/roles |
| `redis` | `8m` | `6 MiB` | `50m` / `64 MiB` | `250m` / `256 MiB` | Cart, cache, rate limits |
| `kafka-0` (KRaft) | `18m` | `523 MiB` | `200m` / `640 MiB` | `750m` / `1024 MiB` | Single-node KRaft |
| `elasticsearch-0` | `6m` | `961 MiB` | `250m` / `1024 MiB` | `750m` / `1536 MiB` | `-Xms512m -Xmx512m` |
| **FlashCart 12-Pod Total** | **`72m`** | **`3,554 MiB`** | **`1,500m` / `4,376 MiB`** | — | **~3.47 GiB idle / ~4.3 GiB req** |
| **K3s + Traefik + CoreDNS + Metrics + cert-manager + OS** | ~`100m` | ~`950 MiB` | — | — | Lightweight K3s control plane |
| **Baseline Node Total (No Always-On Grafana)** | **`~172m`** | **`~4.4 GiB`** | Fits **8 GB RAM** (`CAX21`) with ~3.5 GiB headroom | — | Add 2 GB swapfile as OOM cushion |
| **Optional Observability (Prometheus + Grafana)** | ~`80m` | ~`550 MiB` | Fits **12 GB (OCI)** or **16 GB (`CAX31`)** | — | Keep private via Tailscale/SSH |

**Disk Budget (80 GB NVMe / 200 GB OCI Block):**
- OS + K3s + containerd images (8 FlashCart images + 4 infra images): ~12 GB
- PVCs: `postgres` (10 Gi), `kafka` (10 Gi), `elasticsearch` (10 Gi), `redis` (2 Gi) = 32 Gi allocated (<3 GB actual initially)
- Local backup staging & logs (logrotate capped): ~5 GB
- Free headroom: >30 GB on an 80 GB disk.

---

## 4. Orchestration Decision: Single-Node K3s vs. Docker Compose

| Criterion | Single-Node K3s *(Recommended)* | Docker Compose |
| :--- | :--- | :--- |
| **Manifest Reuse** | Reuses **100%** of `deploy/k8s/base/` & `deploy/k8s/infra/` via one new Kustomize overlay (`overlays/cloud/`) | Requires maintaining a second production Compose file duplicating env vars, probes, and limits |
| **Ingress & Automatic TLS** | Built-in **Traefik v3** + **`cert-manager`** (automated Let's Encrypt issuance & renewal) | Requires adding/configuring Caddy or standalone Traefik |
| **Zero-Downtime Deploys & Rollback** | Native `RollingUpdate`, startup/readiness probes, `kubectl rollout undo deployment/<svc>` | `docker compose up -d` briefly drops containers unless blue/green tooling is added |
| **Network Isolation** | Native Kubernetes `NetworkPolicy` (already authored in [network-policy.yaml](file:///Users/arya/Desktop/FlashKart/deploy/k8s/base/network-policy.yaml)) + ClusterIP-only internal services | Docker bridge networks only |
| **Autoscaling & Metrics** | Built-in Metrics Server + HPA (`api-gateway`, `order-service`) | None |
| **RAM Overhead** | ~500 MiB for K3s server | ~100 MiB for Docker daemon |
| **Portfolio Value** | Demonstrates real production Kubernetes operations on a live public URL | Seen as local-dev tooling |

**Decision:** **Single-Node K3s** (installed with default Traefik, Metrics Server, and `local-path` StorageClass). The ~400 MiB RAM delta is trivial on an 8–12 GB node and eliminates manifest drift between `kind-flashcart-local` and cloud production.

---

## 5. Container Image Publishing (GitHub Container Registry — GHCR)

We reuse every existing `linux/arm64` Dockerfile without modifying application code:
- `api-gateway/Dockerfile`, `catalog-service/Dockerfile`, `search-service/Dockerfile`, `cart-service/Dockerfile`, `inventory-service/Dockerfile`, `order-service/Dockerfile`, `payment-service/Dockerfile`, `frontend/Dockerfile`.

**Image Naming & Versioning Convention:**
- Registry: `ghcr.io/<github-owner>/flashcart-<service>:<tag>`
- Immutable tags: semantic release tags (`v1.0.0`, `v1.0.1`) and Git short SHA (`sha-<7chars>`). **Never deploy `:latest` in Kubernetes manifests.**
- Visibility: **Public** packages on GHCR (free unlimited bandwidth and storage for public repositories; no `imagePullSecrets` rotation needed on K3s) — or private with a read-only `read:packages` PAT stored in a K8s `docker-registry` Secret if the repo is private.

---

## 6. Cloud Overlay Design (`deploy/k8s/overlays/cloud/`)

We will **not** alter `deploy/k8s/overlays/local/`, `scaling/`, or `aws/`. All cloud-specific configuration lives in a new overlay `deploy/k8s/overlays/cloud/`:

1. **`kustomization.yaml`:** References `../../base` and `../../infra`, rewrites all 8 image names/tags to `ghcr.io/<owner>/flashcart-<svc>:<version>`, sets `imagePullPolicy: IfNotPresent`.
2. **`configmap-patch.yaml`:**
   - Sets `GATEWAY_CORS_ALLOWED_ORIGINS: "https://flashcart.arya.dev"` (strict origin, no wildcard `*`).
   - Configures cloud-safe tracing (`TRACING_ENABLED: "false"` on 8 GB `CAX21`, or `"true"` at `0.1` sampling on 12–16 GB node).
   - Configures public demo identity mode (see Section 7).
3. **`ingress.yaml`:**
   - Host: `flashcart.arya.dev`
   - Annotations: `cert-manager.io/cluster-issuer: letsencrypt-prod`, Traefik HTTP->HTTPS permanent redirect middleware, security headers middleware (`Strict-Transport-Security`, `X-Content-Type-Options: nosniff`, `Referrer-Policy: strict-origin-when-cross-origin`, `X-Frame-Options: DENY`).
   - Preserves `/api` -> `api-gateway:8080` (with SSE flush / no response timeout override on `/api/orders/*/events`) and `/` -> `frontend:8080`.
4. **`cluster-issuer.yaml`:** Let's Encrypt ACME `ClusterIssuer` (`letsencrypt-prod` + `letsencrypt-staging` for dry-run verification).
5. **`replicas-resources-patch.yaml`:** Enforces single-instance safety for `inventory-service`, `payment-service`, `catalog-service`, `search-service`, `cart-service`, and bounded HPA (`1..2`) for `api-gateway` and `order-service` within the 8–12 GB node budget.
6. **`backup-cronjob.yaml`:** Nightly `03:00 UTC` `CronJob` running `pg_dump` for `catalog_db`, `inventory_db`, `order_db`, and `payment_db`, compressing with `gzip`, encrypting with `age`, and uploading to Cloudflare R2 (10 GB free) or OCI Object Storage (20 GB free) with 14-day retention.
7. **`secrets` (NEVER committed to Git):** Generated on-host via a guarded script (`deploy/k8s/scripts/cloud-bootstrap-secrets.sh`) using `openssl rand -base64 32` for all 4 DB passwords, `PAYMENT_SIM_ADMIN_TOKEN`, `ORDER_ADMIN_TOKEN`, and backup encryption key.

---

## 7. Security Architecture (Public Portfolio Hardening)

### 7.1 Public Identity Strategy (Critical Design Choice)

In [deploy/k8s/base/configmap.yaml](file:///Users/arya/Desktop/FlashKart/deploy/k8s/base/configmap.yaml), `GATEWAY_ALLOW_UNVERIFIED_USER_HEADER` is `"false"` (fail-closed). For recruiters to click **Add to Cart -> Checkout -> Track Order** and run the **LIVE Idempotency / Saga Labs** without creating an account, we must choose one of two explicit modes before implementation:

| Option | Mechanism | Security Posture | Code Change? |
| :--- | :--- | :--- | :--- |
| **Option A *(Recommended)*: Gateway-Issued Signed Guest Cookie** | `api-gateway` issues an `HttpOnly; Secure; SameSite=Lax` HMAC-signed guest session cookie (`fc_guest_id`) on first visit and injects verified `X-User-Id: guest-<uuid>` downstream, stripping any client-supplied `X-User-Id`. | Prevents visitors from spoofing another visitor's `X-User-Id` to read their cart or orders. Clearly labeled "Anonymous Demo Session" in UI. | Small targeted update to `EdgeAccessControlFilter.java` |
| **Option B *(Zero Backend Code Change)*: Demo-Scoped `X-User-Id` Pass-Through** | Set `GATEWAY_ALLOW_UNVERIFIED_USER_HEADER: "true"` in `overlays/cloud/configmap-patch.yaml`, rely on browser-generated UUIDs (`dev-<uuid>`), Redis rate limits, and 404 ownership checks. | Visitors can only access orders if they guess a 128-bit UUID, and cannot access any admin/payment/internal endpoint—but header spoofing is theoretically possible if a UUID is shared. | **Zero backend code changes** |

*(Please indicate Option A or Option B when approving this plan.)*

### 7.2 Public vs. Private Surface Isolation

| Surface | Exposure | Enforcement Mechanism |
| :--- | :--- | :--- |
| Storefront (`/`) & Engineering Lab (`/lab`) | **Public HTTPS (443)** | Traefik Ingress + Let's Encrypt TLS + HSTS |
| Public Store APIs (`/api/catalog/**`, `/api/search/**`, `/api/cart/**`, `/api/orders/**`) | **Public HTTPS (443)** | `api-gateway` Redis token-bucket rate limits (`20 req/s` reads, `2 req/s` burst `5` on `POST /api/orders`) + strict CORS (`https://flashcart.arya.dev`) |
| Engineering Lab LIVE Demos (`/lab/idempotency`, `/lab/saga`, `/lab/caching`) | **Public HTTPS (443), Bounded** | Uses only public gateway endpoints with isolated `lab-*` user IDs, max 3 requests per click, and gateway rate limits. Destructive/high-load demos remain `RECORDED`. |
| Actuator (`/actuator/**`, `/api/actuator/**`), Internal Inventory, Payment, DLT Replay, Order Timeline | **Strictly Private** | Blocked (`403`) in `EdgeAccessControlFilter.java` + ClusterIP-only Services + `NetworkPolicy` |
| Payment Decline Simulation (`POST /internal/sim-gateway/mode`) | **Strictly Private** | `payment-service` is ClusterIP-only + protected by `PAYMENT_SIM_ADMIN_TOKEN` (never routed through Ingress) |
| Databases & Brokers (Postgres, Redis, Kafka, Elasticsearch) | **Strictly Private** | ClusterIP-only + `NetworkPolicy` + unique strong passwords per service DB |
| Observability (Prometheus, Grafana, Jaeger) & K3s API (`6443`) | **Strictly Private** | Host firewall (`ufw` / Cloud Security List) denies all inbound ports except `80` and `443`; admin access exclusively over **Tailscale VPN** (or SSH key-only tunnel) |

### 7.3 Host & OS Hardening Checklist
- Ubuntu 24.04 LTS (`arm64`), `unattended-upgrades` enabled.
- SSH key-only auth (`PasswordAuthentication no`, `PermitRootLogin no`), `fail2ban` enabled, SSH restricted to Tailscale interface (`tailscale0`) or owner IP.
- Cloud firewall + `ufw`: allow inbound `80/tcp`, `443/tcp` (and `41641/udp` if using Tailscale); default-deny all other inbound ports including `6443`, `2379`, `10250`, `30000-32767`.
- Add 2 GB encrypted swapfile (`vm.swappiness=10`) as last-resort OOM protection during brief JVM/ES spikes.

---

## 8. DNS, HTTPS, CI/CD, Monitoring, Rollback & Recovery

### 8.1 DNS & HTTPS (`https://flashcart.arya.dev`)
- **Prerequisite:** Verify ownership of `arya.dev` (or substitute any owned domain; fallback for testing before domain purchase: `flashcart.<public-ip>.nip.io` with Let's Encrypt).
- **DNS Records:** Create `A` record `flashcart.arya.dev -> <VM Public IPv4>` (and `AAAA` if IPv6 enabled) with TTL `300s`.
- **TLS:** Install `cert-manager` (`v1.17.x`) in K3s; validate first with `letsencrypt-staging`, then switch to `letsencrypt-prod`. Traefik automatically terminates TLS 1.2/1.3 and redirects `http://` -> `https://` (`301`).

### 8.2 CI/CD Pipeline (GitHub Actions)
- **`.github/workflows/ci-build-publish.yml`** (runs on push to `main` or version tags `v*`):
  1. Matrix build changed service(s) + frontend tests (`mvn verify` for affected modules / `npm test` for frontend).
  2. Build `linux/arm64` Docker images on GitHub's native ARM64 runner (`ubuntu-24.04-arm`, free for public repos!) and push to `ghcr.io/<owner>/flashcart-<service>:sha-<short>` and `:vX.Y.Z`.
- **`.github/workflows/deploy-cloud.yml`** (manual `workflow_dispatch` with explicit `image_tag` input — never auto-deploys untested code):
  1. Updates image tags in `deploy/k8s/overlays/cloud/kustomization.yaml` (or runs `kustomize edit set image`).
  2. Connects over Tailscale ephemeral OAuth key (no public port `6443` needed!) and runs `kubectl apply -k deploy/k8s/overlays/cloud/`.
  3. Waits for `kubectl rollout status` across all Deployments and runs a post-deploy smoke test (`GET /`, `GET /lab`, `GET /api/search`, `GET /api/actuator/health == 403`).

### 8.3 Monitoring, Rollback & Recovery
- **External Uptime Monitoring:** Free **UptimeRobot** or **Healthchecks.io** HTTP check every 5 minutes on `https://flashcart.arya.dev/` and `https://flashcart.arya.dev/api/search?size=1`, alerting via email/Discord/Telegram.
- **Backup Heartbeat:** Nightly `pg_dump` CronJob pings a Healthchecks.io dead-man's switch only after encrypted R2/OCI upload succeeds.
- **Fast Rollback (<30s):**
  ```bash
  kubectl -n flashcart rollout undo deployment/<service>
  kubectl -n flashcart rollout status deployment/<service>
  ```
- **Disaster Recovery (Full VM Loss, RTO ~20 min, RPO ≤24h):**
  1. Provision replacement ARM64 VM + install K3s (`curl -sfL https://get.k3s.io | sh -`).
  2. Apply `deploy/k8s/overlays/cloud/` (pulls pinned images from GHCR + provisions fresh PVCs + re-issues TLS cert).
  3. Decrypt latest `pg_dump` backup from R2/OCI and restore `catalog_db`, `inventory_db`, `order_db`, `payment_db`.
  4. Trigger catalog re-seed/reindex (`search-service` rebuilds Elasticsearch index from `catalog_db` events) and run smoke verification.

---

## 9. Estimated Monthly Costs & Cost Controls

| Cost Item | Path A: Hetzner `CAX21` *(Recommended)* | Path B: OCI Always Free ARM64 | Path C: AWS EC2 `t4g.large` *(Not Recommended)* |
| :--- | ---: | ---: | ---: |
| Compute + Disk + Bandwidth | ~$11.50–$12.00 / mo (€10.49–€10.99 net) | **$0.00 / mo** | ~$59.00–$62.00 / mo |
| Container Registry (GHCR) | $0.00 / mo (public repo) | $0.00 / mo (public repo) | $0.00 / mo (GHCR) |
| TLS Certificates (Let's Encrypt) | $0.00 / mo | $0.00 / mo | $0.00 / mo |
| Encrypted DB Backups (Cloudflare R2 <10 GB) | $0.00 / mo | $0.00 / mo (OCI 20 GB Free) | ~$0.25 / mo (S3) |
| Private Admin VPN (Tailscale Personal) | $0.00 / mo | $0.00 / mo | $0.00 / mo |
| Uptime Monitoring (UptimeRobot Free) | $0.00 / mo | $0.00 / mo | $0.00 / mo |
| Domain (`arya.dev` renewal, amortized) | ~$1.00–$1.25 / mo (~$12–$15/yr) | ~$1.00–$1.25 / mo | ~$1.00–$1.25 / mo |
| **Total Estimated Monthly Cost** | **~$13 / month** | **~$1.25 / month** *(domain only)* | **~$61–$64 / month** |

**Cost Controls & Anti-Surprise Guardrails:**
- **Hetzner:** Fixed flat-rate VM pricing; no automatic scaling of billable VMs; disable optional paid backups (€2/mo) in favor of free encrypted R2 `pg_dump`; set monthly billing notification threshold at €15.
- **OCI (if chosen):** Set **OCI Budget Alert at $1/month** + **Compartment Quotas** denying any non-Always-Free compute shapes or block storage >200 GB.
- **Cloudflare R2:** Zero egress fees; 14-day lifecycle rule caps backup storage well under 1 GB (10 GB free limit).

---

## 10. Phase-Wise Implementation Roadmap & Planned File Changes

| Step | Scope | Planned Files |
| :--- | :--- | :--- |
| **17.1** | GHCR publish workflow & image tag script | `.github/workflows/ci-build-publish.yml`, `deploy/k8s/scripts/publish-ghcr.sh` |
| **17.2** | Cloud Kustomize overlay (preserving `local/`, `scaling/`, `aws/`) | `deploy/k8s/overlays/cloud/{kustomization.yaml,configmap-patch.yaml,ingress.yaml,cluster-issuer.yaml,replicas-resources-patch.yaml,backup-cronjob.yaml}` |
| **17.3** | Host bootstrap, secret generator & backup/restore scripts | `deploy/k8s/scripts/{cloud-bootstrap-k3s.sh,cloud-bootstrap-secrets.sh,cloud-restore-db.sh}` |
| **17.4** | Optional signed guest cookie (only if Option A approved) | `api-gateway/.../EdgeAccessControlFilter.java` + unit test |
| **17.5** | VM provisioning, DNS cutover, K3s deploy & live verification | `docs/cloud-deployment.md` (runbook + verified live evidence) |

### Planned Deployment Commands (Executed Only After Approval)

```bash
# 1. Verify overlay renders cleanly locally before touching any cloud host
kubectl kustomize deploy/k8s/overlays/cloud/ > /tmp/cloud-rendered.yaml

# 2. On provisioned ARM64 VM (Ubuntu 24.04): install K3s + cert-manager
curl -sfL https://get.k3s.io | INSTALL_K3S_EXEC="--write-kubeconfig-mode 644" sh -
kubectl apply -f https://github.com/cert-manager/cert-manager/releases/download/v1.17.1/cert-manager.yaml

# 3. Bootstrap unique cloud secrets (never committed to Git) & deploy FlashCart
./deploy/k8s/scripts/cloud-bootstrap-secrets.sh
kubectl apply -k deploy/k8s/overlays/cloud/
kubectl -n flashcart rollout status deployment --all --timeout=300s

# 4. Seed realistic storefront catalog + verify TLS, Store, Lab, Saga & security isolation
./deploy/k8s/scripts/seed-storefront-catalog.sh
```

---

## 11. Acceptance Criteria (Definition of Done for Cloud Deployment)

1. `https://flashcart.arya.dev/` and `https://flashcart.arya.dev/lab` load over valid Let's Encrypt TLS (`HTTP/2 200`, HSTS active, HTTP->HTTPS `301`).
2. All 12 pods are `1/1 Running` on K3s with memory usage under 75% of node capacity.
3. End-to-end checkout (`Search -> Cart -> POST /api/orders -> Confirmed -> ETag 304 -> SSE`) and LIVE `/lab/idempotency` succeed on the public URL.
4. Security audit passes: `403` on `/api/actuator/health`, `/api/internal/inventory`, `/api/payments`, `/api/orders/admin/dlt/replay`; external port scan shows **only ports 80 and 443 open**.
5. Nightly `pg_dump` backup job completes, uploads encrypted archive to R2/OCI, and passes a restore dry-run.
6. Local `kind-flashcart-local` environment and existing tests remain completely unaffected.
