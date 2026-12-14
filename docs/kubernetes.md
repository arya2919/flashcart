# FlashCart Kubernetes Deployment Guide (`docs/kubernetes.md`)

This guide covers deploying and verifying FlashCart on local `kind` (`linux/arm64`) and preparing the `aws` EKS overlay using the Kustomize manifests under `deploy/k8s/`.

---

## 1. Architecture & Directory Layout

- **`deploy/k8s/kind/`**: Named `kind` cluster configs (`flashcart-local` single-node default; `flashcart-3node` optional for hosts with `>= 10–12 GiB` Docker VM RAM).
- **`deploy/k8s/addons/`**: Pinned Helm values for **Traefik v3 (`v3.3.4`)** (maintained Ingress controller, native `arm64`, SSE streaming enabled) and **Metrics Server (`v0.7.2`)**.
- **`deploy/k8s/infra/`**: Local-only pinned stateful dependencies (`postgres:16.16-alpine`, `redis:7.4.2-alpine`, `apache/kafka:3.9.2` KRaft, `elasticsearch:8.17.4`) with `2Gi` PVCs on `kind`'s `standard` StorageClass. Excluded from `overlays/aws`.
- **`deploy/k8s/base/`**: Cloud-agnostic application manifests (Namespace `flashcart`, `ConfigMap`, `secret.example.yaml`, `NetworkPolicy`, and all 7 Deployments + `ClusterIP` Services).
- **`deploy/k8s/overlays/`**:
  - `local/`: Single-node `kind` (`replicas: 1`, `imagePullPolicy: Never`, `sim-gateway` on `payment-service`, dev `X-User-Id` pass-through, Traefik Ingress, bounded HPAs for `api-gateway` `1–3` and `order-service` `1–2`).
  - `scaling/`: Extends `local/` for 3-node / high-RAM hosts (`replicas: 2`, `maxUnavailable: 0 / maxSurge: 1`, `PodDisruptionBudget` `minAvailable: 1` on multi-replica-safe services; keeps `search-service` at `replicas: 1`).
  - `aws/`: Extends `base/` ONLY (no `infra/`), targets RDS, ElastiCache, MSK, OpenSearch, ECR, ALB + ACM TLS, `GATEWAY_ALLOW_UNVERIFIED_USER_HEADER=false`, and omits `sim-gateway`.

---

## 2. Quickstart Commands (`Makefile`)

```bash
# 1. Ensure verified linux/arm64 images exist (built in Phase 12.1)
make images IMAGE_TAG=0.0.1-dev

# 2. Create flashcart-local kind cluster, install Traefik & Metrics Server, load images, sync secrets & deploy
make kind-up IMAGE_TAG=0.0.1-dev

# 3. Seed idempotent demo product + inventory (K8S-DEMO-001)
make k8s-seed

# 4. Verify pods, kubectl top, HPA, internal endpoint isolation, SSE streaming & E2E order through Ingress
make k8s-verify

# 5. Tear down only the flashcart-local kind cluster (guarded — asks for confirmation; never touches Docker Compose)
make kind-down
```

---

## 3. Verified Acceptance Results (2026-12-14)

- **Kustomize Validation:** `overlays/local`, `overlays/scaling`, and `overlays/aws` all render cleanly (`kubectl kustomize`); `aws` verified free of `StatefulSet` and `sim-gateway`.
- **Cluster Footprint:** `11/11` pods `1/1 Running`, node usage `418m` CPU (`4%`) and `4,960Mi` RAM (`62%`) inside Docker Desktop's `7.75 GiB` VM.
- **Internal Isolation:** `api-gateway` serves `/actuator/*` strictly on internal port `9091`; Ingress port `8080` returned `404` for `/actuator/prometheus` and `/actuator/health`, and `403` for `/api/inventory/*`, `/api/payment/*`, and `/api/orders/{id}/timeline`.
- **E2E + SSE + Self-Healing Drills:** See [k8s-drills.md](file:///Users/arya/Desktop/FlashKart/docs/k8s-drills.md) for all 4 executed drills and `8/8` read-only consistency audit results.

---

## 4. Local Limitations & AWS EKS Deployment Considerations

### Local `kind` Limitations
- **Docker Desktop VM Headroom (`7.75 GiB`):** Single-node `kind` fits at `4,960Mi` (`62%`) steady-state; 3-node `kind` (`overlays/scaling`) requires increasing Docker Desktop VM memory to `>= 10–12 GiB` and pausing unrelated local Kind clusters.
- **`NetworkPolicy` Enforcement:** `deploy/k8s/base/network-policy.yaml` is applied and validated, but `kindnet` does not enforce `NetworkPolicy` locally; enforcement activates automatically on EKS (AWS VPC CNI / Cilium / Calico).
- **Single-Replica Services:** `search-service` remains `replicas: 1` (`single-instance-enforced=true` for admin reindex dual-write alias cutover). `order-service` REST/Saga/outbox are multi-replica safe, while live SSE push (`OrderSseRegistry`) is pod-local (`Last-Event-ID` replay works across pods; Redis Pub/Sub live push is a future upgrade).

### AWS EKS Transition (`deploy/k8s/overlays/aws/`)
- **Managed Data Plane:** `overlays/aws` excludes `deploy/k8s/infra/` entirely and targets Amazon RDS PostgreSQL 16 (Multi-AZ), Amazon ElastiCache (Redis 7.x), Amazon MSK (3+ brokers, `RF=3`, `min.insync.replicas=2`), and Amazon OpenSearch Service.
- **Images & Architecture:** Prefer AWS Graviton (`linux/arm64`) EKS nodes to reuse native `arm64` images with immutable Git SHA tags from Amazon ECR; use `docker buildx` multi-platform (`linux/amd64,linux/arm64`) if targeting `x86_64` nodes (see [containerization.md](file:///Users/arya/Desktop/FlashKart/docs/containerization.md)).
- **Edge, Identity & Secrets:** Replace Traefik HTTP with AWS Load Balancer Controller (ALB) + ACM TLS + WAF (`healthcheck-port: 9091`), keep `GATEWAY_ALLOW_UNVERIFIED_USER_HEADER=false` with OIDC/JWT auth, keep `sim-gateway` disabled, and sync `flashcart-secrets` from AWS Secrets Manager via External Secrets Operator.
