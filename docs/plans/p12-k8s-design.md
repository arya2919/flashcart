# Phase 12.2 — Kubernetes Deployment Architecture & Design (`docs/plans/p12-k8s-design.md`)

**Status:** Completed (2026-12-14)  
**Scope:** Design only — local `kind` (`linux/arm64`) cluster architecture, manifest structure, resource budgets, multi-replica safety audit, probes, networking, ingress, autoscaling, and AWS EKS overlay strategy. No cloud provisioning.

---

## 1. Why Kustomize for FlashCart Apps + Helm Only for Third-Party Add-Ons?

| Criterion | **Kustomize (Recommended for FlashCart Apps)** | Helm |
| :--- | :--- | :--- |
| **Native `kubectl` Integration** | Built into `kubectl apply -k` (zero extra CLI or release state) | Requires `helm` CLI and in-cluster release Secrets |
| **Readability & Diffs** | Pure declarative YAML + clean strategic-merge patches per environment | Go templates (`{{ .Values... }}`) obscure final manifests and complicate diffs |
| **Environment Overlays** | First-class `base/` + `overlays/local-kind/` + `overlays/aws-eks/` | Single chart with diverging `values-*.yaml` files |
| **Third-Party Add-Ons** | Not how upstream vendors package operators/controllers | Standard ecosystem packaging (Traefik, Metrics Server, kube-prometheus-stack) |

**Decision:** Use **Kustomize** for all FlashCart application and local-infra manifests (`k8s/base/`, `k8s/infra/`, `k8s/overlays/local-kind/`, `k8s/overlays/aws-eks/`), and use **upstream Helm charts or pinned official manifests** only for third-party cluster add-ons (Ingress controller, Metrics Server).

---

## 2. Local `kind` Topology & CPU/Memory Budget (Apple M4, 7.75 GiB Docker VM)

Based on Phase 11.5 actual measurements (Apple M4 10 cores, `16 GB` host RAM, Docker Desktop **`7.75 GiB`** VM limit):

### Topology Options
1. **Default — Lightweight Single-Node `kind` (`infra/kind/kind-single.yaml`):**
   - 1 `control-plane` node (also runs workloads; default control-plane taint removed by `kind`), `extraPortMappings` binding `127.0.0.1:8080 -> 80` (Ingress HTTP) and `127.0.0.1:8443 -> 443`.
   - Fits comfortably inside Docker Desktop's `7.75 GiB` VM with ~`2.8 GiB` headroom.
2. **Optional — Three-Node `kind` (`infra/kind/kind-3node.yaml`):**
   - 1 `control-plane` + 2 `worker` nodes.
   - **Prerequisite:** Increase Docker Desktop VM memory to **`>= 10–12 GiB`** before use (3 nodes add `~1.5–1.8 GiB` of kubelet/kindnet/containerd overhead). Intended for testing `PodDisruptionBudget`, `topologySpreadConstraints`, and voluntary node drains.

### Single-Node Memory & CPU Budget (Derived from Phase 11.5 Peak Usage)

| Component Group | Phase 11.5 Measured Peak | K8s `requests` (CPU / RAM) | K8s `limits` (CPU / RAM) |
| :--- | :--- | :--- | :--- |
| `kind` control-plane + CoreDNS + Traefik + Metrics Server | *(system)* | `~350m` / `~850 MiB` | *(system managed)* |
| `postgres` (`postgres:16.16-alpine`) | `184 MiB` | `150m` / `256 MiB` | `500m` / `512 MiB` |
| `redis` (`redis:7.4.2-alpine`) | `27 MiB` | `50m` / `64 MiB` | `250m` / `256 MiB` |
| `kafka` (`apache/kafka:3.9.2`, KRaft single-broker) | `732 MiB` | `250m` / `512 MiB` | `1000m` / `1024 MiB` |
| `elasticsearch` (`elasticsearch:8.17.4`, `-Xms512m -Xmx512m`) | `1,031 MiB` | `300m` / `1024 MiB` | `1000m` / `1536 MiB` |
| 7 FlashCart App Pods (`1` replica each, `-Xmx` via `MaxRAMPercentage=70`) | `54–117 MiB` heap (`~250 MiB` RSS each) | `7 x 100m = 700m` / `7 x 256 MiB = 1.75 GiB` | `7 x 500m = 3.5 cores` / `7 x 448 MiB = 3.06 GiB` |
| **Total Steady-State Estimate** | **~`4.6 GiB` actual RSS** | **`1.8 cores` / `4.46 GiB`** | *(burstable within 7.75 GiB VM)* |

---

## 3. Separation of Application Manifests vs. Infrastructure Dependencies

```text
k8s/
├── infra/                     # Local-only stateful dependencies (NOT applied in aws-eks)
│   ├── kustomization.yaml
│   ├── postgres.yaml          # StatefulSet + 2Gi PVC + init-db ConfigMap
│   ├── redis.yaml             # Deployment/StatefulSet (ephemeral cache, no PVC needed)
│   ├── kafka.yaml             # StatefulSet (KRaft single-broker) + 2Gi PVC
│   └── elasticsearch.yaml     # StatefulSet (single-node) + 2Gi PVC
├── base/                      # Cloud-agnostic FlashCart application manifests
│   ├── namespace.yaml         # namespace: flashcart
│   ├── kustomization.yaml
│   ├── configmap.yaml         # Non-sensitive service URLs, sampling, HikariCP caps
│   ├── network-policy.yaml    # Default-deny ingress + explicit allow rules
│   ├── api-gateway.yaml
│   ├── catalog-service.yaml
│   ├── search-service.yaml
│   ├── cart-service.yaml
│   ├── inventory-service.yaml
│   ├── order-service.yaml
│   └── payment-service.yaml
└── overlays/
    ├── local-kind/            # Includes ../../infra, imagePullPolicy: Never, replicas: 1, local Ingress
    └── aws-eks/               # Excludes ../../infra; points to RDS, ElastiCache, MSK, OpenSearch; PDBs + HPA >= 2
```

- **Pinned `arm64`-native infrastructure images:** `postgres:16.16-alpine`, `redis:7.4.2-alpine`, `apache/kafka:3.9.2`, `docker.elastic.co/elasticsearch/elasticsearch:8.17.4`.
- **Persistent storage:** `StatefulSet` `volumeClaimTemplates` using `kind`'s built-in `standard` (`rancher.io/local-path`) StorageClass for `postgres`, `kafka`, and `elasticsearch` (`2Gi` each). `redis` runs intentionally ephemeral (`--save "" --appendonly no`) consistent with Phase 3 cart design.

---

## 4. Multi-Replica Safety Audit (Grounded in Actual Codebase)

| Component / Background Job | Multi-Replica Safe? | Actual Code Mechanism & Caveat |
| :--- | :--- | :--- |
| **`outbox-starter` (`catalog`, `inventory`, `order`, `payment`)** | **YES** | `SELECT ... FOR UPDATE SKIP LOCKED` in `JdbcOutboxStore.claimUnpublishedBatch` ensures disjoint batch claims across replicas (at-least-once delivery). |
| **`SagaOrchestrator` watchdog & replies (`order-service`)** | **YES** | `FOR UPDATE SKIP LOCKED` on `saga_state` + optimistic `version` locking + unique `saga_inbox.message_id`. |
| **Inventory reservation expiry sweeper (`inventory-service`)** | **YES** | Bounded `FOR UPDATE SKIP LOCKED` batches + atomic stock restoration. |
| **Payment reconciliation sweeper (`payment-service`)** | **YES** | Bounded row locking + stable `gateway_idempotency_key` + unique `order_id`. |
| **Order SSE (`GET /orders/{id}/events` in `order-service`)** | **NO (Single-replica caveat)** | `OrderSseRegistry` holds emitters and connection counters in-memory per pod (`afterCommit()` only wakes local pod subscribers). `Last-Event-ID` replay from `order_status_history` still works across pods, but live push requires either `replicas: 1` (local), sticky routing, or a Redis Pub/Sub wake-up bridge (future upgrade). |
| **Search Admin Reindex (`POST /admin/reindex` in `search-service`)** | **NO (Single-instance enforced)** | `single-instance-enforced=true` (Phase 2.4): dual-write coordination during alias cutover assumes 1 instance. Keep `search-service` at `replicas: 1` or run reindex via a dedicated single-runner job. |

---

## 5. Replicas, JVM Memory & Connection Pool Sizing

| Service | `local-kind` Replicas | `aws-eks` Replicas (HPA) | Pod RAM Req / Limit | JVM Heap (`JAVA_TOOL_OPTIONS`) | HikariCP `max-pool-size` |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `api-gateway` | `1` | `2–6` | `256Mi` / `448Mi` | `-XX:MaxRAMPercentage=70.0` | *(none — reactive)* |
| `catalog-service` | `1` | `2–6` | `256Mi` / `448Mi` | `-XX:MaxRAMPercentage=70.0` | `5` |
| `search-service` | `1` | `1` *(see §4)* | `256Mi` / `448Mi` | `-XX:MaxRAMPercentage=70.0` | *(none — ES)* |
| `cart-service` | `1` | `2–6` | `256Mi` / `448Mi` | `-XX:MaxRAMPercentage=70.0` | *(none — Redis)* |
| `inventory-service` | `1` | `2–6` | `256Mi` / `448Mi` | `-XX:MaxRAMPercentage=70.0` | `5` |
| `order-service` | `1` | `1` *(or `2+` with SSE pub/sub)* | `256Mi` / `448Mi` | `-XX:MaxRAMPercentage=70.0` | `5` |
| `payment-service` | `1` | `2–4` | `256Mi` / `448Mi` | `-XX:MaxRAMPercentage=70.0` | `5` |

- **Connection pool safety:** Capping HikariCP at `5` connections per pod keeps total Postgres connections well under PostgreSQL's `max_connections=100` even when `catalog`, `inventory`, `order`, and `payment` scale to 3 replicas each (`12 x 5 = 60` connections).

---

## 6. Probes, Graceful Shutdown & Rolling Updates

- **Spring Boot Kubernetes Probes:** Enable `management.endpoint.health.probes.enabled=true` (automatic on Kubernetes via `spring.main.cloud-platform=kubernetes`, explicitly set in `ConfigMap`) to expose separate `/actuator/health/liveness` and `/actuator/health/readiness`.
  - **`startupProbe`:** `GET /actuator/health/liveness`, `periodSeconds: 5`, `failureThreshold: 30` (allows up to `150s` cold boot without liveness restarts).
  - **`readinessProbe`:** `GET /actuator/health/readiness`, `periodSeconds: 10`, `timeoutSeconds: 3`, `failureThreshold: 3` (removes pod from Service endpoints during startup, shutdown, or dependency failure).
  - **`livenessProbe`:** `GET /actuator/health/liveness`, `periodSeconds: 15`, `timeoutSeconds: 3`, `failureThreshold: 3` (checks JVM/app liveness only—never coupled to external DB/Kafka outages to prevent cascading restart storms).
- **Graceful Shutdown:**
  - `SERVER_SHUTDOWN=graceful`, `SPRING_LIFECYCLE_TIMEOUT_PER_SHUTDOWN_PHASE=25s`
  - `terminationGracePeriodSeconds: 35`
  - `lifecycle.preStop.exec.command: ["sh", "-c", "sleep 5"]` so kube-proxy / Ingress stops routing new requests before Tomcat/Netty stops accepting.
- **Rolling Updates:**
  - `aws-eks` (`replicas >= 2`): `strategy: RollingUpdate`, `maxUnavailable: 0`, `maxSurge: 1` (zero downtime).
  - `local-kind` (`replicas: 1`): `maxUnavailable: 1`, `maxSurge: 0` (avoids transient memory spikes inside 7.75 GiB Docker Desktop).

---

## 7. ConfigMaps, Secrets, DNS & Internal Service Isolation

- **Kubernetes DNS:** All services live in namespace `flashcart`. Intra-cluster URLs use Service DNS (`http://catalog-service:8081`, `http://search-service:8082`, `http://cart-service:8083`, `http://order-service:8085`, `postgres:5432`, `redis:6379`, `kafka:9092`, `elasticsearch:9200`).
- **ConfigMaps vs. Secrets:**
  - Non-sensitive configuration (URLs, timeouts, HikariCP limits, `TRACING_SAMPLING_PROBABILITY`) lives in versioned `ConfigMap`s.
  - Passwords and admin tokens (`*_DB_PASSWORD`, `ORDER_ADMIN_TOKEN`, `SEARCH_ADMIN_TOKEN`, `PAYMENT_SIM_ADMIN_TOKEN`) live in Kubernetes `Secret`s generated from `.env` locally (never committed to git; only `secret.example.yaml` committed) and sourced from AWS Secrets Manager via External Secrets Operator in `aws-eks`.
- **Internal Service Isolation:**
  - **Only `api-gateway`** is exposed through the Ingress (`/` -> `api-gateway:8080`). All 6 backend services are `ClusterIP` only.
  - **Management port separation on `api-gateway`:** In Kubernetes overlays, set `MANAGEMENT_SERVER_PORT=9091` on `api-gateway` so `/actuator/prometheus` is served on internal port `9091` and is completely unreachable from the public Ingress port `8080`.
  - **`NetworkPolicy`:** Defined in `k8s/base/network-policy.yaml` (default-deny ingress + explicit allow from `api-gateway`, peer services like `order-service -> catalog-service`, `cart-service -> catalog-service`, and Prometheus). *Local caveat:* `kind`'s default `kindnet` CNI does not enforce `NetworkPolicy`; enforcement activates automatically on AWS EKS (VPC CNI / Cilium / Calico).

---

## 8. Maintained Ingress Controller, Metrics Server, HPA & PDB

- **Ingress Controller — Traefik v3 (`traefik:v3.3`, maintained, native `arm64`):**
  - *Why not `ingress-nginx`?* Kubernetes `ingress-nginx` is in retirement/maintenance transition. **Traefik v3** is actively maintained, lightweight (`~60 MiB` RAM), native `arm64`, supports both standard Kubernetes `Ingress` and Gateway API, and streams SSE (`GET /api/orders/{id}/events`) cleanly without buffering (`flushInterval: -1`).
- **Metrics Server:** `registry.k8s.io/metrics-server/metrics-server:v0.7.2` (with `--kubelet-insecure-tls` patched strictly in `local-kind`) enables `kubectl top pods/nodes` and HPA.
- **HPA (`autoscaling/v2`):** Applied to `api-gateway`, `catalog-service`, `cart-service`, `inventory-service`, `payment-service` targeting `70%` CPU (`minReplicas: 1 / maxReplicas: 3` in `local-kind` for testing; `minReplicas: 2 / maxReplicas: 10` in `aws-eks`). Excluded from `search-service` and `order-service` until single-instance caveats (§4) are lifted.
- **PDB (`PodDisruptionBudget`):** `minAvailable: 1` defined in `overlays/aws-eks/` (where `replicas >= 2`); intentionally omitted in `local-kind` where `replicas: 1` so node drains and updates never deadlock.

---

## 9. Local `kind` vs. AWS EKS Overlay Comparison

| Concern | `overlays/local-kind` | `overlays/aws-eks` |
| :--- | :--- | :--- |
| **PostgreSQL** | Local `StatefulSet` + `2Gi` PVC | Amazon RDS PostgreSQL 16 (Multi-AZ, isolated DBs/roles) |
| **Redis** | Local ephemeral Deployment | Amazon ElastiCache for Redis 7.x |
| **Kafka** | Local single-broker KRaft `StatefulSet` | Amazon MSK (3+ brokers, `RF=3`, `min.insync.replicas=2`) |
| **Elasticsearch** | Local single-node `StatefulSet` (`512m` heap) | Amazon OpenSearch Service (multi-node) |
| **Secrets** | Local `kubectl create secret` from `.env` | AWS Secrets Manager + External Secrets Operator |
| **Image Pull** | `kind load docker-image` (`imagePullPolicy: Never`) | Amazon ECR (`imagePullPolicy: IfNotPresent`, immutable Git SHA tags) |
| **Ingress / TLS** | Traefik HTTP on `127.0.0.1:8080` | AWS Load Balancer Controller (ALB) + ACM TLS + WAF |
| **Identity** | `SPRING_PROFILES_ACTIVE=local` (`X-User-Id` dev pass-through) | `allow-unverified-user-header=false` + OIDC/JWT auth |
| **Payment Gateway** | `SPRING_PROFILES_ACTIVE=sim-gateway` | Real PSP integration (`sim-gateway` profile disabled) |
