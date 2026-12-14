# Phase 12.4 — Kubernetes Self-Healing Drills Plan (`docs/plans/p12-k8s-drills.md`)

**Status:** Completed (2026-12-14)  
**Deliverable:** `docs/k8s-drills.md` (with reproducible commands, safety guards, and actual measured drill results)  
**Target Cluster / Namespace:** `kind-flashcart-local` / `flashcart`

---

## 1. Prerequisites & Safety Guards

1. **Cluster Readiness Prerequisite (from Prompt 12.3):**
   - `flashcart-local` is created and Traefik `v3.3.4` is deployed, but `metrics-server` and the `flashcart` namespace rollout were blocked by the 3 unrelated `fest-*-control-plane` containers consuming ~990% CPU and 4.68 GiB RAM in Docker Desktop's `7.75 GiB` VM.
   - **Action required before Drill 1:** With explicit user approval, run non-destructive `docker stop` (no removal, no volume deletion) on `fest-release8-control-plane`, `fest-portfolio-control-plane`, and `fest-phase7-control-plane`, finish `deploy/k8s/scripts/kind-up.sh`, run `seed-fixtures.sh`, and verify all pods + HPA + baseline E2E order are green.
2. **Strict Context & Namespace Guards:**
   - Every drill command block begins with:
     ```bash
     test "$(kubectl config current-context)" = "kind-flashcart-local"
     ```
   - Every `kubectl` command passes explicit `-n flashcart`.
   - Zero destructive infrastructure operations (no `kind delete`, no PVC/volume deletion, no database resets).
3. **Isolated Drill Fixtures:**
   - Provision a dedicated drill SKU (`K8S-DRILL-001`, `onHand: 200`) via `seed-fixtures.sh` so drill orders never collide with earlier data and can be audited cleanly.

---

## 2. Planned Drills

### Drill 1 — Delete One `order-service` Pod During Bounded Load
- **Objective:** Verify Kubernetes ReplicaSet self-healing, request continuity, graceful shutdown (`preStop: sleep 5` + `25s` drain), and durable Saga recovery.
- **Setup:** Temporarily scale `order-service` to `replicas: 2` (within its bounded HPA `1..2` cap; REST/Saga/outbox are multi-replica safe, while SSE live push has the documented single-replica caveat so status tracking uses polling/ETag).
- **Execution:**
  1. Start a bounded loop submitting 20 unique orders (`POST http://127.0.0.1:8080/api/orders` with unique `Idempotency-Key`s and `X-User-Id`s).
  2. Mid-flight, delete one `order-service` pod (`kubectl delete pod <pod> -n flashcart`).
  3. Record HTTP responses (accepted `202` vs. any transient errors), replacement pod Ready time, and final Saga terminal statuses after drain.
- **Verification:** Reconcile accepted-order count against `CONFIRMED` orders, payment uniqueness, and inventory stock via `tools/audit/run-consistency-audit.sh` over a temporary `kubectl port-forward svc/postgres 15436:5432 -n flashcart`.
- **Cleanup:** Restore `order-service` to `replicas: 1`.

### Drill 2 — Scale `inventory-service` to Zero, Create Orders, Restore Replicas
- **Objective:** Verify asynchronous Kafka/outbox durability and Saga recovery when a downstream participant is completely unavailable.
- **Execution:**
  1. `kubectl scale deployment/inventory-service --replicas=0 -n flashcart` and verify `0/0` pods.
  2. Submit 5 unique orders through Traefik Ingress (`POST /api/orders`); verify all 5 are accepted (`HTTP 202`) and remain `Processing` (`PENDING` internally).
  3. Wait 15 seconds, then restore `kubectl scale deployment/inventory-service --replicas=1 -n flashcart` and wait for `1/1 Ready`.
  4. Wait for Saga drain (up to 60s) and verify every order reaches a valid terminal state (`Confirmed`, or valid `Cancelled` compensation if step timeout elapsed).
- **Verification:** Run `tools/audit/run-consistency-audit.sh` to confirm zero stuck `HELD` stock, exact stock deduction for `CONFIRMED` orders, and 1:1 payment uniqueness.
- **Cleanup:** `inventory-service` remains at `replicas: 1`.

### Drill 3 — Apply a Deliberately Invalid Image Tag & Roll Back
- **Objective:** Verify zero-downtime protection (`maxUnavailable: 0, maxSurge: 1`) against bad image rollouts and clean recovery via `kubectl rollout undo`.
- **Setup:** Temporarily scale `catalog-service` to `replicas: 2` and patch strategy to `maxUnavailable: 0, maxSurge: 1` (local single-replica overlay uses `maxUnavailable: 1, maxSurge: 0` to conserve RAM).
- **Execution:**
  1. Start a continuous bounded `GET http://127.0.0.1:8080/api/catalog/products` probe (1 req/sec for 30s).
  2. Set an invalid image tag: `kubectl set image deployment/catalog-service catalog-service=flashcart/catalog-service:invalid-drill-tag -n flashcart`.
  3. Observe the new surge pod stall in `ErrImageNeverPull` while the 2 existing pods remain `2/2 Ready` and the probe maintains `100%` `200 OK`.
  4. Roll back: `kubectl rollout undo deployment/catalog-service -n flashcart` and verify `kubectl rollout status` succeeds.
- **Cleanup:** Re-apply `deploy/k8s/overlays/local` (`kubectl apply -k deploy/k8s/overlays/local`) to restore `catalog-service` to `replicas: 1`.

### Drill 4 — Trigger HPA With Bounded k6 Load
- **Objective:** Verify end-to-end Metrics Server + HPA autoscaling (`api-gateway-hpa`: `minReplicas: 1, maxReplicas: 3`, target `70%` CPU on `100m` request).
- **Execution:**
  1. Record baseline `kubectl get hpa -n flashcart` and `kubectl top pods -n flashcart`.
  2. Run a bounded k6 burst (e.g., 25 VUs for 90s against `GET http://127.0.0.1:8080/api/catalog/products` with per-VU `X-User-Id`s) to push `api-gateway` CPU above `70m` (`70%`).
  3. Sample `kubectl get hpa api-gateway-hpa -n flashcart` every 15s to capture CPU %, `TARGETS`, and `REPLICAS` scaling `1 -> 2` (or `3`).
  4. Stop k6 and observe eventual scale-down back to `1` after the configured `120s` stabilization window.
- **Cleanup:** Verify `api-gateway` returns to `1` replica and baseline CPU.

---

## 3. Consistency Audit Strategy

- Port-forward `svc/postgres` locally on a non-conflicting port (`15436:5432`, read-only connections) and run `tools/audit/run-consistency-audit.sh` with credentials from `.env` (never modifying any database rows).
- Verify all 8 consistency rules (`0 <= reserved <= on_hand`, `reserved == SUM(HELD)`, stock reconciliation, confirmed-order inventory/payment match, no orphaned `HELD` stock or uncompensated charges, no duplicate charges/refunds, no stale unresolved Sagas).

---

*Awaiting explicit user approval of this plan (and permission to non-destructively `docker stop` the 3 unrelated `fest-*-control-plane` containers so `flashcart-local` can complete its rollout) before executing any drills.*
