#!/usr/bin/env bash
set -euo pipefail

# Non-destructively provisions isolated BENCH-* products and stock for k6 load tests.
# Never modifies or deletes existing SEED-* products or development orders.

CATALOG_URL="${CATALOG_URL:-http://127.0.0.1:8081}"
SEARCH_URL="${SEARCH_URL:-http://127.0.0.1:8082}"
INVENTORY_URL="${INVENTORY_URL:-http://127.0.0.1:8084}"
HOT_STOCK="${HOT_STOCK:-100}"
CHECKOUT_STOCK="${CHECKOUT_STOCK:-100000}"
RUN_ID="${RUN_ID:-$(date +%s | tail -c 6)}"
FIXTURES_FILE="${FIXTURES_FILE:-tools/load/.fixtures.json}"

mkdir -p "$(dirname "$FIXTURES_FILE")" tools/load/results

for cmd in curl jq; do
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "ERROR: '$cmd' is required." >&2
    exit 1
  fi
done

# Discover an existing category ID from catalog-service (create one only if none exists)
CATEGORY_ID="$(curl -sf "$CATALOG_URL/categories" | jq -r '(if type == "array" then .[0].id else .items[0].id end) // empty')"
if [[ -z "$CATEGORY_ID" ]]; then
  CATEGORY_ID="$(curl -sf -X POST "$CATALOG_URL/categories" \
    -H "Content-Type: application/json" \
    -H "Idempotency-Key: bench-cat-init" \
    -d '{"name":"Benchmark Category","slug":"benchmark-category"}' | jq -r '.id')"
fi

ensure_product() {
  local sku="$1"
  local name="$2"
  local price_cents="$3"
  local currency="$4"
  local stock="$5"

  # Try creating with deterministic idempotency key; if already created, fetch via search/catalog
  local resp code body pid
  resp="$(curl -sS -w "\n%{http_code}" -X POST "$CATALOG_URL/products" \
    -H "Content-Type: application/json" \
    -H "Idempotency-Key: bench-prod-$sku" \
    -d "$(jq -n --arg sku "$sku" --arg name "$name" --argjson price "$price_cents" \
      --arg cur "$currency" --arg cat "$CATEGORY_ID" \
      '{sku: $sku, name: $name, description: ("Isolated k6 benchmark fixture " + $sku), priceCents: $price, currency: $cur, categoryId: $cat}')")"
  code="$(echo "$resp" | tail -n1)"
  body="$(echo "$resp" | sed '$d')"
  if [[ "$code" == "201" || "$code" == "200" ]]; then
    pid="$(echo "$body" | jq -r '.id')"
  else
    # Fallback: look up by SKU in catalog list
    pid="$(curl -sf "$CATALOG_URL/products?size=100" | jq -r --arg sku "$sku" '.items[]? | select(.sku == $sku) | .id' | head -n1)"
  fi

  if [[ -z "$pid" || "$pid" == "null" ]]; then
    echo "ERROR: Could not create or locate benchmark product $sku (HTTP $code: $body)" >&2
    exit 1
  fi

  curl -sf -X PUT "$INVENTORY_URL/inventory/$sku" \
    -H "Content-Type: application/json" \
    -d "{\"onHand\": $stock}" >/dev/null

  echo "$pid"
}

BROWSE_IDS=()
for i in 1 2 3; do
  pid="$(ensure_product "BENCH-BROWSE-$i" "Benchmark Laptop Model $i" $((50000 + i * 1000)) "USD" 10000)"
  BROWSE_IDS+=("$pid")
done

CHECKOUT_SKU="BENCH-CHECKOUT-1"
CHECKOUT_PRICE=1999
CHECKOUT_CURRENCY="USD"
CHECKOUT_PID="$(ensure_product "$CHECKOUT_SKU" "Benchmark Checkout Item" "$CHECKOUT_PRICE" "$CHECKOUT_CURRENCY" "$CHECKOUT_STOCK")"

HOT_SKU="BENCH-HOT-$(echo "$RUN_ID" | tr '[:lower:]' '[:upper:]')"
HOT_PRICE=2499
HOT_CURRENCY="USD"
HOT_PID="$(ensure_product "$HOT_SKU" "Benchmark Flash Deal $RUN_ID" "$HOT_PRICE" "$HOT_CURRENCY" "$HOT_STOCK")"

# Allow catalog outbox -> Kafka -> search-service indexing to catch up briefly
sleep 2

jq -n \
  --arg runId "$RUN_ID" \
  --arg b1 "${BROWSE_IDS[0]}" \
  --arg b2 "${BROWSE_IDS[1]}" \
  --arg b3 "${BROWSE_IDS[2]}" \
  --arg cPid "$CHECKOUT_PID" \
  --arg cSku "$CHECKOUT_SKU" \
  --argjson cPrice "$CHECKOUT_PRICE" \
  --arg cCur "$CHECKOUT_CURRENCY" \
  --arg hPid "$HOT_PID" \
  --arg hSku "$HOT_SKU" \
  --argjson hPrice "$HOT_PRICE" \
  --arg hCur "$HOT_CURRENCY" \
  --argjson hStock "$HOT_STOCK" \
  '{
    runId: $runId,
    browseProductIds: [$b1, $b2, $b3],
    searchTerms: ["Benchmark", "Vertex", "Laptop"],
    checkoutProduct: { id: $cPid, sku: $cSku, priceCents: $cPrice, currency: $cCur },
    hotItem: { id: $hPid, sku: $hSku, priceCents: $hPrice, currency: $hCur, initialStock: $hStock }
  }' > "$FIXTURES_FILE"

echo "Provisioned isolated benchmark fixtures -> $FIXTURES_FILE (hotSku=$HOT_SKU, onHand=$HOT_STOCK)"
