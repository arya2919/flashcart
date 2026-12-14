# FlashCart Kubernetes Self-Healing Drills (`docs/k8s-drills.md`)

**Executed:** 2026-12-14  
**Cluster / Context:** `kind-flashcart-local` (`kind v0.33.0`, Kubernetes `v1.37.0`, single-node `linux/arm64`)  
**Namespace:** `flashcart`  
**Images:** Verified `flashcart/*:0.0.1-dev` (`linux/arm64`, non-root UID `10001`, read-only rootfs + `/tmp` `emptyDir`)  
**Host / Docker VM:** Apple M4 (10 cores, 16 GB RAM), Docker Desktop `7.75 GiB` VM

> **Safety Guard:** Every drill asserts `kubectl config current-context == kind-flashcart-local` and targets `-n flashcart` explicitly. Zero destructive infrastructure operations (no cluster deletion, no PVC deletion, no database wipes).

---

## Baseline Cluster Snapshot (Before Drills)

- **Node usage (`kubectl top nodes`):** `418m` CPU (`4%`), `4,960Mi` RAM (`62%`)
- **Pods (`11/11` Ready):** `postgres-0` (`80Mi`), `redis` (`5Mi`), `kafka-0` (`355Mi`), `elasticsearch-0` (`933Mi`), `api-gateway` (`201–207Mi`), `cart-service` (`177Mi`), `catalog-service` (`288Mi`), `inventory-service` (`266Mi`), `order-service` (`273Mi`), `payment-service` (`275Mi`), `search-service` (`219Mi`).
- **Internal endpoint isolation via Traefik Ingress (`http://127.0.0.1:8080`):**
  - `GET /actuator/prometheus` -> `404` (`MANAGEMENT_SERVER_PORT=9091` isolated off Ingress port `8080`)
  - `GET /actuator/health` -> `404`
  - `GET /api/inventory/K8S-DEMO-001` -> `403`
  - `GET /api/payment/health` -> `403`
  - `GET /api/orders/00000000-0000-0000-0000-000000000000/timeline` -> `403`
- **Baseline E2E Order + SSE through Traefik Ingress:** Order `91705079-8841-4089-a329-23a214a3a8d6` transitioned `Placed` (`id:1`) -> `Processing` (`id:2`) -> `Confirmed` (`id:5`) in `~8.6s` with live unbuffered `text/event-stream` delivery.

---

## Drill 1 — Delete One `order-service` Pod Under Bounded Load

### Prerequisites & Guarded Commands
- Drill fixture `K8S-DRILL-001` (`id=5d4db82d-6469-4729-bedf-33712b6c4868`, `onHand=200`, `priceCents=2499`).
- Temporarily set `order-service-hpa` `minReplicas: 2` (within its bounded `1..2` cap; REST, SagaOrchestrator, and outbox are multi-replica safe).

```bash
test "$(kubectl config current-context)" = "kind-flashcart-local"
kubectl patch hpa order-service-hpa -n flashcart --type=merge -p '{"spec":{"minReplicas":2}}'
kubectl rollout status deployment/order-service -n flashcart --timeout=120s

# Submit 20 unique orders through Traefik Ingress (http://127.0.0.1:8080/api/orders)
# Delete 1 order-service pod at order #8 (kubectl delete pod <victim> -n flashcart --wait=false)
# Wait for replacement pod Ready + Saga drain, then restore minReplicas=1:
kubectl patch hpa order-service-hpa -n flashcart --type=merge -p '{"spec":{"minReplicas":1}}'
```

### Expected vs. Measured Results
| Metric | Expected | Measured Result |
| :--- | :--- | :--- |
| Victim pod deleted | 1 of 2 `order-service` pods | `order-service-569b457794-k5gnk` deleted at order #8 (`t=7s`) |
| HTTP order acceptance | `20/20` accepted (`0` 5xx) | **`20/20` `HTTP 202` (`rate_limited=0`, `failed_http=0`)** |
| Replacement pod Ready | New pod scheduled & Ready | `order-service-569b457794-h5n9m` Ready in **`41s`** |
| Terminal Saga outcomes | `20/20` `Confirmed`, `0` lost | **`20/20` `Confirmed`, `0` `Cancelled`, `0` non-terminal** |

### Cleanup / Rollback
- Patched `order-service-hpa` back to `minReplicas: 1`.

---

## Drill 2 — Scale `inventory-service` to Zero, Create Orders, Restore Replicas

### Prerequisites & Guarded Commands
```bash
test "$(kubectl config current-context)" = "kind-flashcart-local"
kubectl scale deployment/inventory-service --replicas=0 -n flashcart
kubectl wait --for=delete pod -l app=inventory-service -n flashcart --timeout=60s

# Submit 5 unique orders via http://127.0.0.1:8080/api/orders, wait 15s, then restore:
kubectl scale deployment/inventory-service --replicas=1 -n flashcart
kubectl rollout status deployment/inventory-service -n flashcart --timeout=120s
```

### Expected vs. Measured Results
| Metric | Expected | Measured Result |
| :--- | :--- | :--- |
| Order creation while `inventory=0` | Accepted (`202`), stays non-terminal | **`5/5` `HTTP 202` (`PENDING` / public `Placed` after 15s)** |
| Recovery time after scale to `1` | Pod Ready & Kafka consumer resumes | **`37s`** to `1/1 Ready` (`inventory-service-6fd4cb85f-mxzdt`) |
| Terminal outcomes after drain | All `5` `Confirmed` (or valid compensation) | **`5/5` `Confirmed`, `0` `Cancelled`, `0` non-terminal** |

### Cross-Service Consistency Audit (Post-Drill 1 + Drill 2)
Executed read-only against `svc/postgres` over temporary `kubectl port-forward -n flashcart svc/postgres 15436:5432`:
```bash
POSTGRES_PORT=15436 POSTGRES_HOST=127.0.0.1 tools/audit/run-consistency-audit.sh --all --sku-prefix K8S-
```
**Measured Result:** **`8/8 rules PASSED, 0 FAILED`** (stock bounds, reserved == SUM(HELD), stock conservation, confirmed order/inventory/payment match, zero orphaned HELD stock or uncompensated charges, zero duplicate charges/refunds, zero overdue reservations, zero unresolved Sagas).

---

## Drill 3 — Apply a Deliberately Invalid Image Tag & Roll Back

### Prerequisites & Guarded Commands
- Local overlay uses `replicas: 1, maxUnavailable: 1, maxSurge: 0` to stay within the `7.75 GiB` Docker VM. Temporarily patch `catalog-service` to `replicas: 2, maxUnavailable: 0, maxSurge: 1` (matching `scaling`/`aws` overlays) before injecting the bad image.

```bash
test "$(kubectl config current-context)" = "kind-flashcart-local"
kubectl patch deployment/catalog-service -n flashcart --type=merge \
  -p '{"spec":{"replicas":2,"strategy":{"type":"RollingUpdate","rollingUpdate":{"maxUnavailable":0,"maxSurge":1}}}}'
kubectl rollout status deployment/catalog-service -n flashcart --timeout=120s

kubectl set image deployment/catalog-service catalog-service=flashcart/catalog-service:invalid-drill-tag -n flashcart
# Probe GET http://127.0.0.1:8080/api/catalog/products?size=5 for 20s, then roll back & restore:
kubectl rollout undo deployment/catalog-service -n flashcart
kubectl rollout status deployment/catalog-service -n flashcart --timeout=120s
kubectl apply -k deploy/k8s/overlays/local
```

### Expected vs. Measured Results
| Metric | Expected | Measured Result |
| :--- | :--- | :--- |
| Surge pod status | Stalls in `ErrImageNeverPull` | `catalog-service-b457547b-lnvkk`: `0/1 ErrImageNeverPull` |
| Existing pods during bad rollout | `2/2` stay `1/1 Running` | `catalog-service-6c46c7d569-sngzx` & `-vcjqd` stayed `1/1 Running` |
| Read availability during bad rollout | `20/20` `HTTP 200` | **`20/20` `HTTP 200 OK` (`failed=0`)** |
| Rollback duration (`rollout undo`) | Immediate termination of bad pod | **`0s`** (`deployment "catalog-service" successfully rolled out`) |

### Cleanup / Rollback
- Re-applied `deploy/k8s/overlays/local` to restore `catalog-service` to `replicas: 1`.

---

## Drill 4 — Trigger HPA With Bounded k6 Load

### Prerequisites & Guarded Commands
- `api-gateway-hpa`: `minReplicas: 1`, `maxReplicas: 3`, target `70%` CPU on `100m` request, `scaleDown.stabilizationWindowSeconds: 120`.
- Bounded 30-VU, 75-second k6 burst against `GET http://127.0.0.1:8080/api/catalog/products?size=5` with per-VU `X-User-Id: hpa-vu-${__VU}`.

```bash
test "$(kubectl config current-context)" = "kind-flashcart-local"
kubectl get hpa -n flashcart
# Run bounded k6 (30 VUs, 75s) while polling `kubectl get hpa api-gateway-hpa -n flashcart`
# Stop k6 and observe scale-down after the 120s stabilization window.
```

### Measured Timeline & Results
- **k6 Load Summary:** `7,064` requests (`93.85 req/s`), **`100.00%` checks passed**, **`0.00%` HTTP failures**, `avg=318.93ms`, `p(95)=704.66ms`, `max=4.19s`.

| Phase / Elapsed | HPA `TARGETS` (CPU) | `REPLICAS` | Observed Behavior |
| :--- | :--- | :--- | :--- |
| Baseline (`t=0s`) | `8% / 70%` | `1` | Steady-state (`8m`, `211Mi`) |
| Load `t=15s` | `12% / 70%` | `1` | First Metrics Server scrape window |
| Load `t=30s` | `272% / 70%` | `1` | Threshold crossed (`272m` on 1 pod) |
| Load `t=45s` | `500% / 70%` | **`3`** | **Scaled `1 -> 3` (`maxReplicas: 3`)** |
| Load `t=60s` | `500% / 70%` | `3` | All 3 pods serving (`498–500m` each) |
| Load `t=75s` | `489% / 70%` | `3` | Load ends |
| Cooldown `+30s` | `228% / 70%` | `3` | Rolling CPU window decaying |
| Cooldown `+60s..+150s` | `8%–18% / 70%` | `3` | Held by `stabilizationWindowSeconds: 120` |
| Cooldown `+180s` | `15% / 70%` | **`1`** | **Cleanly scaled back down to `1` replica** |

---

## Known Limitations & Operational Notes

1. **Docker Desktop VM Headroom (`7.75 GiB`):** Running 3 unrelated `fest-*-control-plane` Kind clusters alongside `flashcart-local` saturated CPU (~990%) and caused API server TLS handshake timeouts. Stopping those 3 unrelated containers non-destructively resolved the contention immediately.
2. **Cold-Boot Restarts on Fresh `kind` Start:** On initial cold boot, `catalog-service`, `inventory-service`, `order-service`, and `payment-service` logged 4–5 restarts while `postgres-0` finished pulling and initializing its 4 databases. Once `postgres-0` became Ready, all services stabilized with `0` subsequent restarts.
3. **Single-Replica Caveats Preserved:** `search-service` remained at `replicas: 1` (`single-instance-enforced=true` for reindex). `order-service` REST/Saga/outbox proved multi-replica safe in Drill 1, while live SSE push (`OrderSseRegistry`) remains pod-local (`Last-Event-ID` replay works across pods; Redis Pub/Sub live push is a future upgrade).
4. **NetworkPolicy on `kindnet`:** `deploy/k8s/base/network-policy.yaml` is applied and validated, but `kind`'s default `kindnet` CNI does not enforce `NetworkPolicy` locally; enforcement activates on EKS (VPC CNI / Cilium / Calico).
5. **Initial JVM Startup CPU Spikes:** During initial cold boot, JVM JIT compilation briefly triggered `api-gateway-hpa` (`100m` CPU request) before settling to `8%`. In production (`aws` overlay), `minReplicas: 2` and higher CPU requests (`250m–500m`) smooth out cold-start spikes.

---

## What to Learn

1. **Graceful Shutdown + Multi-Replica Routing (`Drill 1`):** Combining `preStop: sleep 5`, `SERVER_SHUTDOWN=graceful`, and `2` replicas let us delete a live `order-service` pod mid-traffic with `0` HTTP errors and `20/20` Sagas completing cleanly.
2. **Outbox + Kafka as a Fault Buffer (`Drill 2`):** Because `order-service` persists commands atomically to its local `outbox_event` table and returns `202 Accepted` without synchronously calling `inventory-service`, a complete `inventory-service` outage (`replicas=0`) only delayed fulfillment—never dropped an order or violated stock/payment invariants (`8/8` audit PASS).
3. **Zero-Downtime Rollout Safety (`Drill 3`) & HPA Feedback Loops (`Drill 4`):** `maxUnavailable: 0, maxSurge: 1` isolated an invalid image tag (`ErrImageNeverPull`) with `20/20` `200 OK` availability, while Metrics Server + HPA (`stabilizationWindowSeconds: 120`) scaled `api-gateway` `1 -> 3` in 45s under 93.85 req/s load and scaled cleanly back to `1` without flapping.
