#!/usr/bin/env bash
set -euo pipefail

CLUSTER_NAME="${CLUSTER_NAME:-flashcart-local}"
EXPECTED_CONTEXT="kind-${CLUSTER_NAME}"
NAMESPACE="flashcart"
INGRESS_URL="${INGRESS_URL:-http://127.0.0.1:8080}"
DEMO_SKU="${DEMO_SKU:-K8S-DEMO-001}"
DEMO_STOCK="${DEMO_STOCK:-50}"

CURRENT_CONTEXT="$(kubectl config current-context 2>/dev/null || true)"
if [[ "$CURRENT_CONTEXT" != "$EXPECTED_CONTEXT" ]]; then
  echo "ERROR: kubectl context is '${CURRENT_CONTEXT}', expected '${EXPECTED_CONTEXT}'." >&2
  exit 1
fi

PF_PID=""
cleanup() {
  if [[ -n "$PF_PID" ]]; then
    kill "$PF_PID" 2>/dev/null || true
  fi
}
trap cleanup EXIT

echo "1. Ensuring demo category exists via Ingress (${INGRESS_URL})..."
CAT_ID="$(curl -sf "${INGRESS_URL}/api/catalog/categories" | jq -r '.[]? | select(.slug == "k8s-demo") | .id' | head -n1)"
if [[ -z "$CAT_ID" || "$CAT_ID" == "null" ]]; then
  CAT_ID="$(curl -sf -X POST "${INGRESS_URL}/api/catalog/categories" \
    -H "Content-Type: application/json" \
    -H "Idempotency-Key: k8s-demo-cat-001" \
    -d '{"name":"Kubernetes Demo","slug":"k8s-demo"}' | jq -r '.id')"
fi
echo "   Category ID: ${CAT_ID}"

echo "2. Ensuring ACTIVE demo product '${DEMO_SKU}' exists via Ingress..."
PROD_RESP="$(curl -sS -w "\n%{http_code}" -X POST "${INGRESS_URL}/api/catalog/products" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: k8s-demo-prod-${DEMO_SKU}" \
  -d "$(jq -n --arg sku "$DEMO_SKU" --arg cat "$CAT_ID" \
    '{sku:$sku, name:"FlashCart K8s Demo Headphones", description:"Kubernetes E2E verification product", priceCents:2499, currency:"USD", categoryId:$cat}')")"
PROD_CODE="$(echo "$PROD_RESP" | tail -n1)"
PROD_BODY="$(echo "$PROD_RESP" | sed '$d')"

if [[ "$PROD_CODE" == "201" || "$PROD_CODE" == "200" ]]; then
  PROD_ID="$(echo "$PROD_BODY" | jq -r '.id')"
else
  PROD_ID="$(curl -sf "${INGRESS_URL}/api/catalog/products?size=100" | jq -r --arg sku "$DEMO_SKU" '.items[]? | select(.sku == $sku) | .id' | head -n1)"
fi
echo "   Product ID: ${PROD_ID} (SKU=${DEMO_SKU})"

echo "3. Provisioning inventory (${DEMO_STOCK} units) via internal port-forward to inventory-service..."
kubectl port-forward -n "$NAMESPACE" svc/inventory-service 18084:8084 >/tmp/k8s-pf-inv.log 2>&1 &
PF_PID=$!
for _ in $(seq 1 20); do
  if curl -sf http://127.0.0.1:18084/actuator/health/readiness >/dev/null 2>&1; then
    break
  fi
  sleep 0.5
done

curl -sf -X PUT "http://127.0.0.1:18084/inventory/${DEMO_SKU}" \
  -H "Content-Type: application/json" \
  -d "{\"onHand\": ${DEMO_STOCK}}" | jq .

echo "4. Waiting briefly for catalog outbox -> Kafka -> Elasticsearch indexing..."
for _ in $(seq 1 15); do
  FOUND="$(curl -sf "${INGRESS_URL}/api/search?q=Headphones" 2>/dev/null | jq -r --arg id "$PROD_ID" '.items[]? | select(.id == $id) | .id' | head -n1 || true)"
  if [[ "$FOUND" == "$PROD_ID" ]]; then
    echo "   Indexed in search-service: ${PROD_ID}"
    exit 0
  fi
  sleep 1
done

echo "WARNING: Product created and stocked (${PROD_ID}), but search index did not reflect it within 15s."
