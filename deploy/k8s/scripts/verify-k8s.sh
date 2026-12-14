#!/usr/bin/env bash
set -euo pipefail

CLUSTER_NAME="${CLUSTER_NAME:-flashcart-local}"
EXPECTED_CONTEXT="kind-${CLUSTER_NAME}"
NAMESPACE="flashcart"
INGRESS_URL="${INGRESS_URL:-http://127.0.0.1:8080}"
DEMO_SKU="${DEMO_SKU:-K8S-DEMO-001}"

CURRENT_CONTEXT="$(kubectl config current-context 2>/dev/null || true)"
if [[ "$CURRENT_CONTEXT" != "$EXPECTED_CONTEXT" ]]; then
  echo "ERROR: kubectl context is '${CURRENT_CONTEXT}', expected '${EXPECTED_CONTEXT}'." >&2
  exit 1
fi

echo "=== 1. Pod, Service, Ingress & HPA Status ==="
kubectl get pods,svc,ingress,hpa -n "$NAMESPACE"

echo ""
echo "=== 2. Metrics Server & Resource Usage ==="
kubectl top nodes
kubectl top pods -n "$NAMESPACE"

echo ""
echo "=== 3. Internal Endpoint Isolation via Traefik Ingress (${INGRESS_URL}) ==="
for path in \
  "/actuator/prometheus" \
  "/actuator/health" \
  "/api/inventory/${DEMO_SKU}" \
  "/api/payment/health" \
  "/api/orders/00000000-0000-0000-0000-000000000000/timeline"; do
  code="$(curl -sS -o /dev/null -w "%{http_code}" "${INGRESS_URL}${path}")"
  echo "  GET ${path} -> HTTP ${code}"
  if [[ "$code" == "200" ]]; then
    echo "ERROR: Internal endpoint '${path}' was publicly accessible!" >&2
    exit 1
  fi
done

echo ""
echo "=== 4. E2E Order Flow (with SSE Streaming) Through Traefik Ingress ==="
USER_ID="k8s-e2e-user-$(date +%s)"
PROD_JSON="$(curl -sf "${INGRESS_URL}/api/search?q=Headphones" | jq -c '.items[0]')"
PROD_ID="$(echo "$PROD_JSON" | jq -r '.id')"
PRICE_CENTS="$(echo "$PROD_JSON" | jq -r '.priceCents')"
CURRENCY="$(echo "$PROD_JSON" | jq -r '.currency')"

if [[ -z "$PROD_ID" || "$PROD_ID" == "null" ]]; then
  echo "ERROR: Demo product not found via ${INGRESS_URL}/api/search. Run seed-fixtures.sh first." >&2
  exit 1
fi

echo "  Found product via Ingress search: id=${PROD_ID}, price=${PRICE_CENTS} ${CURRENCY}"

# Add to cart via Ingress
curl -sf -X POST "${INGRESS_URL}/api/cart/items" \
  -H "Content-Type: application/json" \
  -H "X-User-Id: ${USER_ID}" \
  -H "Idempotency-Key: k8s-cart-${USER_ID}" \
  -d "{\"productId\":\"${PROD_ID}\",\"quantity\":1}" >/dev/null
echo "  Added to cart via Ingress."

# Create order via Ingress
ORDER_RESP="$(curl -sf -X POST "${INGRESS_URL}/api/orders" \
  -H "Content-Type: application/json" \
  -H "X-User-Id: ${USER_ID}" \
  -H "Idempotency-Key: k8s-order-${USER_ID}" \
  -d "{\"currency\":\"${CURRENCY}\",\"items\":[{\"productId\":\"${PROD_ID}\",\"quantity\":1,\"expectedUnitPriceCents\":${PRICE_CENTS}}]}")"
ORDER_ID="$(echo "$ORDER_RESP" | jq -r '.id')"
echo "  Created order via Ingress: id=${ORDER_ID} (initial status=$(echo "$ORDER_RESP" | jq -r '.status'))"

# Stream SSE events through Traefik -> api-gateway -> order-service
SSE_LOG="/tmp/k8s-sse-${ORDER_ID}.log"
rm -f "$SSE_LOG"
curl -sS -N --max-time 20 \
  -H "Accept: text/event-stream" \
  -H "X-User-Id: ${USER_ID}" \
  "${INGRESS_URL}/api/orders/${ORDER_ID}/events" > "$SSE_LOG" 2>&1 &
SSE_PID=$!

FINAL_STATUS=""
for _ in $(seq 1 30); do
  STATUS_JSON="$(curl -sf -H "X-User-Id: ${USER_ID}" "${INGRESS_URL}/api/orders/${ORDER_ID}/status")"
  FINAL_STATUS="$(echo "$STATUS_JSON" | jq -r '.status')"
  if [[ "$FINAL_STATUS" == "Confirmed" || "$FINAL_STATUS" == "Cancelled" ]]; then
    break
  fi
  sleep 1
done

sleep 1
kill "$SSE_PID" 2>/dev/null || true
wait "$SSE_PID" 2>/dev/null || true

echo "  Final public status: ${FINAL_STATUS}"
echo "  SSE stream snippet:"
head -n 12 "$SSE_LOG" | sed 's/^/    /'

if [[ "$FINAL_STATUS" != "Confirmed" ]]; then
  echo "ERROR: Expected order status 'Confirmed', got '${FINAL_STATUS}'." >&2
  exit 1
fi

if ! grep -q "event:" "$SSE_LOG"; then
  echo "ERROR: SSE stream did not deliver any events through Ingress." >&2
  exit 1
fi

echo "=== All Kubernetes acceptance checks PASSED ==="
