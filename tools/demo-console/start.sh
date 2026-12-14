#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
MODE="${DEMO_MODE:-kind}"
CLUSTER_CONTEXT="kind-flashcart-local"
NAMESPACE="flashcart"

if [[ "${DEMO_CONSOLE_ENABLED:-}" != "true" ]]; then
  echo "ERROR: Refusing to start without DEMO_CONSOLE_ENABLED=true (local-only safeguard)." >&2
  exit 1
fi

PIDS=()
cleanup() {
  for p in "${PIDS[@]:-}"; do
    kill "$p" 2>/dev/null || true
  done
}
trap cleanup EXIT INT TERM

if [[ "$MODE" == "kind" ]]; then
  CURRENT_CTX="$(kubectl config current-context 2>/dev/null || true)"
  if [[ "$CURRENT_CTX" != "$CLUSTER_CONTEXT" ]]; then
    echo "ERROR: kubectl context is '${CURRENT_CTX}', expected '${CLUSTER_CONTEXT}'." >&2
    exit 1
  fi

  export ORDER_ADMIN_TOKEN="$(kubectl get secret flashcart-secrets -n "$NAMESPACE" -o jsonpath='{.data.ORDER_ADMIN_TOKEN}' | base64 -d)"
  export PAYMENT_SIM_ADMIN_TOKEN="$(kubectl get secret flashcart-secrets -n "$NAMESPACE" -o jsonpath='{.data.PAYMENT_SIM_ADMIN_TOKEN}' | base64 -d)"

  echo "Opening temporary local port-forwards to kind-flashcart-local internal services..."
  kubectl port-forward -n "$NAMESPACE" svc/api-gateway 19091:9091 >/tmp/dc-pf-gw.log 2>&1 & PIDS+=($!)
  kubectl port-forward -n "$NAMESPACE" svc/catalog-service 18081:8081 >/tmp/dc-pf-cat.log 2>&1 & PIDS+=($!)
  kubectl port-forward -n "$NAMESPACE" svc/search-service 18082:8082 >/tmp/dc-pf-srch.log 2>&1 & PIDS+=($!)
  kubectl port-forward -n "$NAMESPACE" svc/cart-service 18083:8083 >/tmp/dc-pf-cart.log 2>&1 & PIDS+=($!)
  kubectl port-forward -n "$NAMESPACE" svc/inventory-service 18084:8084 >/tmp/dc-pf-inv.log 2>&1 & PIDS+=($!)
  kubectl port-forward -n "$NAMESPACE" svc/order-service 18085:8085 >/tmp/dc-pf-ord.log 2>&1 & PIDS+=($!)
  kubectl port-forward -n "$NAMESPACE" svc/payment-service 18086:8086 >/tmp/dc-pf-pay.log 2>&1 & PIDS+=($!)
  kubectl port-forward -n "$NAMESPACE" svc/postgres 15436:5432 >/tmp/dc-pf-pg.log 2>&1 & PIDS+=($!)
  sleep 2
fi

cd "$SCRIPT_DIR"
exec npm run start
