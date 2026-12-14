# Phase 12.3 — Kubernetes Deployment Implementation Plan (`docs/plans/p12-k8s-implementation.md`)

**Status:** Completed (2026-12-14)  
**Depends On:** Approved [p12-k8s-design.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p12-k8s-design.md) and verified `flashcart/*:0.0.1-dev` `linux/arm64` images from Phase 12.1.  
**Target Directory:** `deploy/k8s/`

---

## 1. Directory & File Layout

```text
deploy/k8s/
├── kind/
│   ├── kind-single.yaml              # Named cluster: flashcart-local (1 node, 127.0.0.1:8080/8443 -> 80/443)
│   └── kind-3node.yaml               # Named cluster: flashcart-3node (1 control-plane + 2 workers, >=10-12 GiB VM)
├── addons/
│   ├── traefik-values.yaml           # Pinned Traefik v3 Helm values (arm64, SSE flushInterval=-1, low RAM)
│   └── metrics-server-local.yaml     # Pinned Metrics Server v0.7.2 + --kubelet-insecure-tls patch for kind
├── scripts/
│   ├── kind-up.sh                    # Guarded cluster create, add-ons install, image load, secret sync & apply
│   ├── kind-down.sh                  # Guarded cluster delete (explicit cluster-name & confirmation guard)
│   ├── load-images.sh                # Loads only required flashcart/*:<TAG> images into named kind cluster
│   ├── init-secrets.sh               # Creates/updates flashcart-secrets from .env (never commits secrets)
│   ├── seed-fixtures.sh              # Idempotent demo product + inventory provisioning via API (no DB reset)
│   └── verify-k8s.sh                 # Verifies pods Ready, HPA/Metrics Server, isolation, SSE & E2E order
├── infra/                            # Local-only pinned arm64 stateful dependencies (excluded from aws overlay)
│   ├── kustomization.yaml
│   ├── postgres-init-configmap.yaml  # Mirrors infra/postgres/01-init-databases.sh & init.sql
│   ├── postgres.yaml                 # StatefulSet (postgres:16.16-alpine) + 2Gi PVC + ClusterIP Service
│   ├── redis.yaml                    # Deployment (redis:7.4.2-alpine, ephemeral) + ClusterIP Service
│   ├── kafka.yaml                    # StatefulSet (apache/kafka:3.9.2 KRaft) + 2Gi PVC + Headless/ClusterIP
│   └── elasticsearch.yaml            # StatefulSet (elasticsearch:8.17.4, 512m heap) + 2Gi PVC + ClusterIP
├── base/                             # Cloud-agnostic FlashCart application manifests
│   ├── kustomization.yaml
│   ├── namespace.yaml                # namespace: flashcart
│   ├── configmap.yaml                # Service DNS URLs, HikariCP caps, probes, graceful shutdown, timeouts
│   ├── secret.example.yaml           # Template documenting required Secret keys (never applied directly)
│   ├── network-policy.yaml           # Default-deny ingress + explicit allow rules (enforced on EKS)
│   ├── api-gateway.yaml              # Deployment + ClusterIP (8080 app, 9091 management)
│   ├── catalog-service.yaml          # Deployment + ClusterIP (8081)
│   ├── search-service.yaml           # Deployment + ClusterIP (8082, replicas: 1)
│   ├── cart-service.yaml             # Deployment + ClusterIP (8083)
│   ├── inventory-service.yaml        # Deployment + ClusterIP (8084)
│   ├── order-service.yaml            # Deployment + ClusterIP (8085)
│   └── payment-service.yaml          # Deployment + ClusterIP (8086)
└── overlays/
    ├── local/                        # Single-node kind overlay (includes ../../infra)
    │   ├── kustomization.yaml
    │   ├── configmap-patch.yaml      # local profiles, dev X-User-Id, sim-gateway, TRACING_ENABLED=false
    │   ├── replicas-rolling-patch.yaml # replicas: 1, maxUnavailable: 1, maxSurge: 0, imagePullPolicy: Never
    │   ├── ingress.yaml              # Traefik Ingress (/ -> api-gateway:8080, SSE streaming enabled)
    │   └── hpa.yaml                  # Bounded HPA: api-gateway (1-3), order-service (1-2) @ 70% CPU
    ├── scaling/                      # Multi-replica / 3-node kind overlay (extends ../local)
    │   ├── kustomization.yaml
    │   ├── replicas-rolling-patch.yaml # replicas: 2 on multi-replica-safe services, maxUnavailable: 0/maxSurge: 1
    │   ├── pdb.yaml                  # minAvailable: 1 on services with replicas >= 2
    │   └── hpa-patch.yaml            # Bounded HPA: api-gateway (2-6), order-service (1-2)
    └── aws/                          # EKS overlay (extends ../../base ONLY — no ../../infra)
        ├── kustomization.yaml
        ├── configmap-patch.yaml      # RDS, ElastiCache, MSK, OpenSearch endpoints; allow-unverified-user-header=false
        ├── replicas-rolling-patch.yaml # replicas >= 2 on safe services, search-service=1, ECR tags, IfNotPresent
        ├── pdb.yaml                  # minAvailable: 1 for multi-replica services
        ├── hpa.yaml                  # Bounded HPA: api-gateway (2-10), order-service (1-4)*, catalog/cart/inv/pay
        └── ingress.yaml              # AWS Load Balancer Controller (ALB) + ACM TLS annotations
```

- **Makefile updates:** Add convenience targets (`kind-up`, `kind-down`, `k8s-deploy`, `k8s-verify`) delegating to `deploy/k8s/scripts/`.
- **Docs updates:** Create `docs/kubernetes.md` documenting cluster lifecycle, overlay usage, verification results, and multi-replica caveats.

---

## 2. Key Configuration & Security Details

### Container Security Context (All 7 App Deployments)
- Pod-level: `runAsNonRoot: true`, `runAsUser: 10001`, `runAsGroup: 10001`, `fsGroup: 10001`, `seccompProfile.type: RuntimeDefault`.
- Container-level: `allowPrivilegeEscalation: false`, `capabilities.drop: ["ALL"]`, `readOnlyRootFilesystem: false` (Spring Boot / Tomcat temp dir `/tmp`; or `emptyDir` mounted at `/tmp` if we enable `readOnlyRootFilesystem: true` — we will mount an `emptyDir` at `/tmp` and enable `readOnlyRootFilesystem: true` for defense-in-depth).

### Probes, JVM & Graceful Shutdown (All 7 App Deployments)
- `MANAGEMENT_ENDPOINT_HEALTH_PROBES_ENABLED: "true"`, `SPRING_MAIN_CLOUD_PLATFORM: "kubernetes"`, `SERVER_SHUTDOWN: "graceful"`, `SPRING_LIFECYCLE_TIMEOUT_PER_SHUTDOWN_PHASE: "25s"`.
- `JAVA_TOOL_OPTIONS: "-XX:MaxRAMPercentage=70.0 -XX:+ExitOnOutOfMemoryError"`.
- `SPRING_DATASOURCE_HIKARI_MAXIMUM_POOL_SIZE: "5"` on the 4 PostgreSQL-backed services (`catalog`, `inventory`, `order`, `payment`).
- `terminationGracePeriodSeconds: 35` + `lifecycle.preStop.exec: ["sh", "-c", "sleep 5"]`.
- `startupProbe` (`/actuator/health/liveness`, `periodSeconds: 5`, `failureThreshold: 30`), `readinessProbe` (`/actuator/health/readiness`, `periodSeconds: 10`, `timeoutSeconds: 3`, `failureThreshold: 3`), `livenessProbe` (`/actuator/health/liveness`, `periodSeconds: 15`, `timeoutSeconds: 3`, `failureThreshold: 3`).
- On `api-gateway`: `MANAGEMENT_SERVER_PORT: "9091"` so probes and Prometheus target port `9091` while Ingress only routes to port `8080`, preventing public `/actuator/*` exposure.

### Real Service DNS, Kafka Listeners & Credentials
- **Intra-cluster DNS (`namespace: flashcart`):**
  - `CATALOG_SERVICE_URL=http://catalog-service:8081`, `SEARCH_SERVICE_URL=http://search-service:8082`, `CART_SERVICE_URL=http://cart-service:8083`, `ORDER_SERVICE_URL=http://order-service:8085`.
  - `REDIS_HOST=redis`, `REDIS_PORT=6379`, `ELASTICSEARCH_URIS=http://elasticsearch:9200`.
  - `CATALOG_DB_URL=jdbc:postgresql://postgres:5432/catalog_db` (and `inventory_db`, `order_db`, `payment_db`).
- **Kafka KRaft (`deploy/k8s/infra/kafka.yaml`):**
  - `KAFKA_LISTENERS=INTERNAL://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093`
  - `KAFKA_ADVERTISED_LISTENERS=INTERNAL://kafka:9092`
  - `KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka-0.kafka-headless.flashcart.svc.cluster.local:9093`
  - All app pods use `KAFKA_BOOTSTRAP_SERVERS=kafka:9092`.
- **Secrets (`flashcart-secrets`):**
  - Created via `init-secrets.sh` from local `.env` (idempotent `kubectl create secret ... --dry-run=client -o yaml | kubectl apply -f -`), containing `POSTGRES_USER`, `POSTGRES_PASSWORD`, `CATALOG_DB_PASSWORD`, `INVENTORY_DB_PASSWORD`, `ORDER_DB_PASSWORD`, `PAYMENT_DB_PASSWORD`, `CATALOG_INTERNAL_TOKEN`, `SEARCH_ADMIN_TOKEN`, `ORDER_ADMIN_TOKEN`, `PAYMENT_SIM_ADMIN_TOKEN`.

### Multi-Replica Safety & Bounded HPA
- **`search-service`:** Fixed at `replicas: 1` in all overlays (`single-instance-enforced=true` for admin reindex).
- **`order-service`:** Bounded HPA (`minReplicas: 1, maxReplicas: 2` in `local`/`scaling`, `1–4` in `aws`). `SagaOrchestrator`, `outbox-starter`, and REST endpoints are fully multi-replica safe (`FOR UPDATE SKIP LOCKED` + inbox idempotency). Live SSE push (`OrderSseRegistry`) has a documented single-replica caveat; `Last-Event-ID` replay from `order_status_history` works across replicas, and full multi-replica live push is documented as a future Redis Pub/Sub upgrade.
- **`api-gateway`:** Bounded HPA (`minReplicas: 1, maxReplicas: 3` in `local`, `2–6` in `scaling`, `2–10` in `aws`), stateless reactive pod backed by shared Redis rate limiter.

---

## 3. Safety Guards in Scripts

1. **Cluster Context Guard:** Every script asserts `kubectl config current-context` equals `kind-flashcart-local` (or `kind-flashcart-3node` when explicitly selected) before running any `kubectl` mutation—never touches any unrelated kubeconfig context.
2. **Namespace Guard:** All commands pass explicit `-n flashcart`.
3. **Destructive Guard (`kind-down.sh`):** Refuses to delete unless cluster name matches `flashcart-*` AND requires interactive confirmation (`yes`) or explicit `--confirm-delete-cluster` flag. Never touches Docker Compose containers or volumes.
4. **Image Loading (`load-images.sh`):** Checks `docker image inspect` for the exact `IMAGE_TAG` (default `0.0.1-dev`) and loads only the 7 FlashCart service images into the target `kind` cluster—reusing existing images with zero redundant builds.
5. **Memory Awareness (`kind-up.sh`):** Warns if Docker Compose FlashCart containers are running alongside `kind` inside the 7.75 GiB VM (does not stop them automatically).

---

## 4. Verification & Acceptance Plan

1. **Manifest Validation:** `kubectl kustomize deploy/k8s/overlays/local`, `overlays/scaling`, and `overlays/aws` all render cleanly with zero errors.
2. **Cluster & Deployment:** Run `deploy/k8s/scripts/kind-up.sh`, wait for all 4 infra pods + 7 app pods + Traefik + Metrics Server to reach `Ready`.
3. **HPA & Metrics:** Verify `kubectl top nodes`, `kubectl top pods -n flashcart`, and `kubectl get hpa -n flashcart` show live CPU percentages (not `<unknown>`).
4. **Internal Endpoint Isolation:** Confirm `http://127.0.0.1:8080/actuator/prometheus`, `/api/inventory/...`, `/api/payment/...`, and `/api/orders/{id}/timeline` (without admin token) are blocked (`404`/`403`/`401`) through Traefik Ingress, while `/actuator/prometheus` is reachable internally on `api-gateway:9091`.
5. **Gateway SSE Streaming:** Verify `GET http://127.0.0.1:8080/api/orders/{id}/events` streams `text/event-stream` events live through Traefik -> `api-gateway` -> `order-service` without buffering.
6. **E2E Order Through Ingress:** Run `seed-fixtures.sh` (idempotent demo product + stock) and execute `GATEWAY_URL=http://127.0.0.1:8080 tools/e2e/place-order.sh` to verify a full `CONFIRMED` order through Traefik Ingress end-to-end.

---

*Awaiting explicit user approval before creating files under `deploy/k8s/` or creating the `kind` cluster.*
