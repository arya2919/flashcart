#!/usr/bin/env bash
set -euo pipefail

# FlashCart End-to-End Order Flow Demo
# Executes a full checkout through API Gateway (search -> catalog -> cart -> order -> SSE/poll)
# and verifies post-order inventory and payment invariants.
#
# Exit codes:
#   0  Expected terminal status and all stock/payment invariants verified
#   1  Usage error or missing local dependencies (curl, jq)
#   2  Required service unhealthy or unreachable
#   3  No ACTIVE product with sufficient provisioned inventory found
#   4  Cart or order API request failed
#   5  Timed out waiting for terminal order status
#   6  Unexpected terminal status or post-order invariant violation

GATEWAY_URL="${GATEWAY_URL:-http://127.0.0.1:8080}"
CATALOG_URL="${CATALOG_URL:-http://127.0.0.1:8081}"
SEARCH_URL="${SEARCH_URL:-http://127.0.0.1:8082}"
CART_URL="${CART_URL:-http://127.0.0.1:8083}"
INVENTORY_URL="${INVENTORY_URL:-http://127.0.0.1:8084}"
ORDER_URL="${ORDER_URL:-http://127.0.0.1:8085}"
PAYMENT_URL="${PAYMENT_URL:-http://127.0.0.1:8086}"

USER_ID="${USER_ID:-demo-user}"
SEARCH_QUERY=""
PRODUCT_ID=""
QUANTITY="1"
MODE="sse"
TIMEOUT_SECONDS="60"
DECLINE="false"
SIM_MODE_CHANGED="false"

usage() {
  cat <<'EOF'
Usage:
  tools/e2e/place-order.sh [options]
  PAYMENT_SIM_ADMIN_TOKEN=<token> tools/e2e/place-order.sh --decline [options]

Options:
  --gateway-url <url>     API Gateway base URL (default: http://127.0.0.1:8080)
  --user-id <id>          Trusted X-User-Id header value (default: demo-user)
  --query <text>          Optional search query for product discovery (default: empty)
  --product-id <uuid>     Specific ACTIVE product UUID (skips search discovery)
  --quantity <int>        Order quantity 1-99 (default: 1)
  --mode <sse|poll>       Status tracking mode (default: sse, with ETag poll fallback)
  --timeout <seconds>     Max seconds to wait for terminal status (default: 60)
  --decline               Force simulated payment decline via authorized sim-gateway control
  --inventory-url <url>   Internal inventory-service URL for stock checks (default: http://127.0.0.1:8084)
  --payment-url <url>     Internal payment-service URL for payment checks (default: http://127.0.0.1:8086)
  -h, --help              Show this help
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --gateway-url) GATEWAY_URL="$2"; shift 2 ;;
    --user-id) USER_ID="$2"; shift 2 ;;
    --query) SEARCH_QUERY="$2"; shift 2 ;;
    --product-id) PRODUCT_ID="$2"; shift 2 ;;
    --quantity) QUANTITY="$2"; shift 2 ;;
    --mode) MODE="$2"; shift 2 ;;
    --timeout) TIMEOUT_SECONDS="$2"; shift 2 ;;
    --decline) DECLINE="true"; shift ;;
    --inventory-url) INVENTORY_URL="$2"; shift 2 ;;
    --payment-url) PAYMENT_URL="$2"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown option: $1" >&2; usage; exit 1 ;;
  esac
done

for cmd in curl jq; do
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "ERROR: required command '$cmd' is not installed." >&2
    exit 1
  fi
done

if [[ "$MODE" != "sse" && "$MODE" != "poll" ]]; then
  echo "ERROR: --mode must be 'sse' or 'poll' (got '$MODE')." >&2
  exit 1
fi

if ! [[ "$QUANTITY" =~ ^[0-9]+$ ]] || (( QUANTITY < 1 || QUANTITY > 99 )); then
  echo "ERROR: --quantity must be an integer between 1 and 99." >&2
  exit 1
fi

if ! [[ "$TIMEOUT_SECONDS" =~ ^[0-9]+$ ]] || (( TIMEOUT_SECONDS < 1 )); then
  echo "ERROR: --timeout must be a positive integer." >&2
  exit 1
fi

if [[ "$DECLINE" == "true" && -z "${PAYMENT_SIM_ADMIN_TOKEN:-}" ]]; then
  echo "ERROR: --decline requires PAYMENT_SIM_ADMIN_TOKEN in the environment." >&2
  exit 1
fi

gen_uuid() {
  if command -v uuidgen >/dev/null 2>&1; then
    uuidgen | tr '[:upper:]' '[:lower:]'
  else
    cat /proc/sys/kernel/random/uuid
  fi
}

now_iso() {
  date -u +"%Y-%m-%dT%H:%M:%SZ"
}

restore_sim_mode() {
  if [[ "$SIM_MODE_CHANGED" == "true" ]]; then
    curl -sS -o /dev/null -X POST "$PAYMENT_URL/sim-gateway/admin/mode" \
      -H "Content-Type: application/json" \
      -H "X-Admin-Token: ${PAYMENT_SIM_ADMIN_TOKEN}" \
      -d '{"mode":"SUCCESS"}' || true
    SIM_MODE_CHANGED="false"
    echo "[$(now_iso)] Restored payment sim-gateway mode -> SUCCESS"
  fi
}
trap restore_sim_mode EXIT

check_health() {
  local name="$1"
  local url="$2"
  local body
  local code
  body="$(curl -sS --max-time 5 -w "\n%{http_code}" "$url/actuator/health" 2>/dev/null || printf "\n000")"
  code="$(echo "$body" | tail -n1)"
  body="$(echo "$body" | sed '$d')"
  local status
  status="$(echo "$body" | jq -r '.status // "UNKNOWN"' 2>/dev/null || echo "UNKNOWN")"
  if [[ "$code" != "200" || "$status" != "UP" ]]; then
    echo "ERROR: $name ($url/actuator/health) is unhealthy (HTTP $code, status=$status)." >&2
    exit 2
  fi
  echo "[$(now_iso)] Health OK: $name ($url)"
}

echo "=== FlashCart E2E Order Demo (mode=$MODE, decline=$DECLINE, user=$USER_ID) ==="
echo "[$(now_iso)] Step 1: Checking service health..."
check_health "api-gateway" "$GATEWAY_URL"
check_health "catalog-service" "$CATALOG_URL"
check_health "search-service" "$SEARCH_URL"
check_health "cart-service" "$CART_URL"
check_health "inventory-service" "$INVENTORY_URL"
check_health "order-service" "$ORDER_URL"
check_health "payment-service" "$PAYMENT_URL"

echo "[$(now_iso)] Step 2: Discovering an ACTIVE product with provisioned inventory (qty >= $QUANTITY)..."
SELECTED_PRODUCT_ID=""
SELECTED_SKU=""
SELECTED_NAME=""
SELECTED_PRICE_CENTS=""
SELECTED_CURRENCY=""
BEFORE_ON_HAND=""
BEFORE_RESERVED=""
BEFORE_AVAILABLE=""

select_if_stocked() {
  local pid="$1"
  local cat_resp cat_code cat_body
  cat_resp="$(curl -sS --max-time 5 -w "\n%{http_code}" "$GATEWAY_URL/api/catalog/products/$pid")"
  cat_code="$(echo "$cat_resp" | tail -n1)"
  cat_body="$(echo "$cat_resp" | sed '$d')"
  if [[ "$cat_code" != "200" ]]; then
    return 1
  fi
  local p_status p_sku p_name p_price p_currency
  p_status="$(echo "$cat_body" | jq -r '.status // ""')"
  if [[ "$p_status" != "ACTIVE" ]]; then
    return 1
  fi
  p_sku="$(echo "$cat_body" | jq -r '.sku')"
  p_name="$(echo "$cat_body" | jq -r '.name')"
  p_price="$(echo "$cat_body" | jq -r '.priceCents')"
  p_currency="$(echo "$cat_body" | jq -r '.currency')"

  local inv_resp inv_code inv_body
  inv_resp="$(curl -sS --max-time 5 -w "\n%{http_code}" "$INVENTORY_URL/inventory/$p_sku")"
  inv_code="$(echo "$inv_resp" | tail -n1)"
  inv_body="$(echo "$inv_resp" | sed '$d')"
  if [[ "$inv_code" != "200" ]]; then
    return 1
  fi
  local avail on_hand reserved
  avail="$(echo "$inv_body" | jq -r '.available // 0')"
  on_hand="$(echo "$inv_body" | jq -r '.onHand // 0')"
  reserved="$(echo "$inv_body" | jq -r '.reserved // 0')"
  if (( avail < QUANTITY )); then
    return 1
  fi

  SELECTED_PRODUCT_ID="$pid"
  SELECTED_SKU="$p_sku"
  SELECTED_NAME="$p_name"
  SELECTED_PRICE_CENTS="$p_price"
  SELECTED_CURRENCY="$p_currency"
  BEFORE_ON_HAND="$on_hand"
  BEFORE_RESERVED="$reserved"
  BEFORE_AVAILABLE="$avail"
  return 0
}

if [[ -n "$PRODUCT_ID" ]]; then
  if ! select_if_stocked "$PRODUCT_ID"; then
    echo "ERROR: Product $PRODUCT_ID is not ACTIVE or does not have >= $QUANTITY available stock." >&2
    exit 3
  fi
else
  search_resp="$(curl -sS --max-time 10 -G "$GATEWAY_URL/api/search" \
    --data-urlencode "q=$SEARCH_QUERY" \
    --data-urlencode "size=20" \
    -w "\n%{http_code}")"
  search_code="$(echo "$search_resp" | tail -n1)"
  search_body="$(echo "$search_resp" | sed '$d')"
  if [[ "$search_code" != "200" ]]; then
    echo "ERROR: Search failed (HTTP $search_code): $search_body" >&2
    exit 3
  fi
  while IFS= read -r candidate_id; do
    [[ -z "$candidate_id" ]] && continue
    if select_if_stocked "$candidate_id"; then
      break
    fi
  done < <(echo "$search_body" | jq -r '.items[]? | select(.status == "ACTIVE") | .id')
fi

if [[ -z "$SELECTED_PRODUCT_ID" ]]; then
  echo "ERROR: No ACTIVE product with provisioned inventory (available >= $QUANTITY) found." >&2
  exit 3
fi

echo "[$(now_iso)] Selected product: id=$SELECTED_PRODUCT_ID sku=$SELECTED_SKU name=\"$SELECTED_NAME\" price=${SELECTED_PRICE_CENTS} ${SELECTED_CURRENCY}"
echo "[$(now_iso)] Baseline inventory: sku=$SELECTED_SKU onHand=$BEFORE_ON_HAND reserved=$BEFORE_RESERVED available=$BEFORE_AVAILABLE"

echo "[$(now_iso)] Step 3: Adding item to cart via API Gateway..."
CART_IDEM_KEY="e2e-cart-$(gen_uuid)"
cart_payload="$(jq -n --arg pid "$SELECTED_PRODUCT_ID" --argjson qty "$QUANTITY" '{productId: $pid, quantity: $qty}')"
cart_resp="$(curl -sS --max-time 10 -w "\n%{http_code}" -X POST "$GATEWAY_URL/api/cart/items" \
  -H "Content-Type: application/json" \
  -H "X-User-Id: $USER_ID" \
  -H "Idempotency-Key: $CART_IDEM_KEY" \
  -d "$cart_payload")"
cart_code="$(echo "$cart_resp" | tail -n1)"
cart_body="$(echo "$cart_resp" | sed '$d')"
if [[ "$cart_code" != "200" && "$cart_code" != "201" ]]; then
  echo "ERROR: Add to cart failed (HTTP $cart_code): $cart_body" >&2
  exit 4
fi
echo "[$(now_iso)] Cart updated (HTTP $cart_code, Idempotency-Key=$CART_IDEM_KEY)"

if [[ "$DECLINE" == "true" ]]; then
  echo "[$(now_iso)] Configuring payment sim-gateway mode -> DECLINE (authorized dev control)..."
  sim_resp="$(curl -sS --max-time 5 -w "\n%{http_code}" -X POST "$PAYMENT_URL/sim-gateway/admin/mode" \
    -H "Content-Type: application/json" \
    -H "X-Admin-Token: ${PAYMENT_SIM_ADMIN_TOKEN}" \
    -d '{"mode":"DECLINE"}')"
  sim_code="$(echo "$sim_resp" | tail -n1)"
  sim_body="$(echo "$sim_resp" | sed '$d')"
  if [[ "$sim_code" != "200" ]]; then
    echo "ERROR: Failed to enable DECLINE simulation mode (HTTP $sim_code): $sim_body" >&2
    exit 4
  fi
  SIM_MODE_CHANGED="true"
fi

echo "[$(now_iso)] Step 4: Creating order via API Gateway..."
ORDER_IDEM_KEY="e2e-order-$(gen_uuid)"
order_payload="$(jq -n \
  --arg currency "$SELECTED_CURRENCY" \
  --arg pid "$SELECTED_PRODUCT_ID" \
  --argjson qty "$QUANTITY" \
  --argjson price "$SELECTED_PRICE_CENTS" \
  '{currency: $currency, items: [{productId: $pid, quantity: $qty, expectedUnitPriceCents: $price}]}')"

order_resp="$(curl -sS --max-time 10 -w "\n%{http_code}" -X POST "$GATEWAY_URL/api/orders" \
  -H "Content-Type: application/json" \
  -H "X-User-Id: $USER_ID" \
  -H "Idempotency-Key: $ORDER_IDEM_KEY" \
  -d "$order_payload")"
order_code="$(echo "$order_resp" | tail -n1)"
order_body="$(echo "$order_resp" | sed '$d')"
if [[ "$order_code" != "202" && "$order_code" != "200" ]]; then
  echo "ERROR: Create order failed (HTTP $order_code): $order_body" >&2
  exit 4
fi
ORDER_ID="$(echo "$order_body" | jq -r '.id')"
echo "[$(now_iso)] Order created: id=$ORDER_ID (HTTP $order_code, Idempotency-Key=$ORDER_IDEM_KEY)"

echo "[$(now_iso)] Step 5: Monitoring public status (mode=$MODE, timeout=${TIMEOUT_SECONDS}s)..."
FINAL_STATUS=""
LAST_SEEN_STATUS=""
DEADLINE=$(( $(date +%s) + TIMEOUT_SECONDS ))

poll_until_terminal() {
  local etag=""
  local header_file
  header_file="$(mktemp)"
  while (( $(date +%s) <= DEADLINE )); do
    local -a headers=(-H "X-User-Id: $USER_ID")
    if [[ -n "$etag" ]]; then
      headers+=(-H "If-None-Match: $etag")
    fi
    local resp code body
    resp="$(curl -sS --max-time 5 -D "$header_file" -w "\n%{http_code}" "${headers[@]}" \
      "$GATEWAY_URL/api/orders/$ORDER_ID/status")"
    code="$(echo "$resp" | tail -n1)"
    body="$(echo "$resp" | sed '$d')"
    if [[ "$code" == "200" ]]; then
      etag="$(awk -F': ' 'tolower($1)=="etag" {gsub(/\r/,"",$2); print $2}' "$header_file" | tail -n1)"
      local st msg ts
      st="$(echo "$body" | jq -r '.status')"
      msg="$(echo "$body" | jq -r '.message')"
      ts="$(echo "$body" | jq -r '.updatedAt')"
      if [[ "$st" != "$LAST_SEEN_STATUS" ]]; then
        echo "[$ts] [poll] status=$st — $msg"
        LAST_SEEN_STATUS="$st"
      fi
      if [[ "$st" == "Confirmed" || "$st" == "Cancelled" ]]; then
        FINAL_STATUS="$st"
        rm -f "$header_file"
        return 0
      fi
    fi
    sleep 1
  done
  rm -f "$header_file"
  return 1
}

if [[ "$MODE" == "sse" ]]; then
  remaining=$(( DEADLINE - $(date +%s) ))
  (( remaining < 1 )) && remaining=1
  current_id=""
  while IFS= read -r line; do
    line="${line%$'\r'}"
    if [[ "$line" == id:* ]]; then
      current_id="${line#id:}"
      current_id="${current_id# }"
    elif [[ "$line" == data:* ]]; then
      payload="${line#data:}"
      payload="${payload# }"
      st="$(echo "$payload" | jq -r '.status // ""' 2>/dev/null || echo "")"
      msg="$(echo "$payload" | jq -r '.message // ""' 2>/dev/null || echo "")"
      ts="$(echo "$payload" | jq -r '.timestamp // ""' 2>/dev/null || echo "")"
      if [[ -n "$st" && "$st" != "$LAST_SEEN_STATUS" ]]; then
        echo "[$ts] [sse id=$current_id] status=$st — $msg"
        LAST_SEEN_STATUS="$st"
      fi
      if [[ "$st" == "Confirmed" || "$st" == "Cancelled" ]]; then
        FINAL_STATUS="$st"
        break
      fi
    fi
  done < <(curl -sS -N --max-time "$remaining" \
    -H "X-User-Id: $USER_ID" \
    -H "Accept: text/event-stream" \
    "$GATEWAY_URL/api/orders/$ORDER_ID/events" 2>/dev/null || true)

  if [[ -z "$FINAL_STATUS" ]]; then
    echo "[$(now_iso)] SSE stream closed before terminal status; falling back to ETag polling..."
    poll_until_terminal || true
  fi
else
  poll_until_terminal || true
fi

if [[ -z "$FINAL_STATUS" ]]; then
  echo "ERROR: Timed out after ${TIMEOUT_SECONDS}s waiting for terminal order status (last=$LAST_SEEN_STATUS)." >&2
  exit 5
fi

echo "[$(now_iso)] Step 6: Verifying post-order inventory and payment invariants..."
after_inv="$(curl -sS --max-time 5 "$INVENTORY_URL/inventory/$SELECTED_SKU")"
AFTER_ON_HAND="$(echo "$after_inv" | jq -r '.onHand')"
AFTER_RESERVED="$(echo "$after_inv" | jq -r '.reserved')"
AFTER_AVAILABLE="$(echo "$after_inv" | jq -r '.available')"

pay_resp="$(curl -sS --max-time 5 -w "\n%{http_code}" "$PAYMENT_URL/payments/orders/$ORDER_ID")"
pay_code="$(echo "$pay_resp" | tail -n1)"
pay_body="$(echo "$pay_resp" | sed '$d')"
PAYMENT_STATUS="$(echo "$pay_body" | jq -r '.status // "NONE"' 2>/dev/null || echo "NONE")"

echo "[$(now_iso)] Final order status:   $FINAL_STATUS"
echo "[$(now_iso)] Final inventory:      sku=$SELECTED_SKU onHand=$AFTER_ON_HAND (was $BEFORE_ON_HAND), reserved=$AFTER_RESERVED (was $BEFORE_RESERVED), available=$AFTER_AVAILABLE (was $BEFORE_AVAILABLE)"
echo "[$(now_iso)] Final payment status: $PAYMENT_STATUS (HTTP $pay_code)"

if [[ "$DECLINE" == "true" ]]; then
  if [[ "$FINAL_STATUS" != "Cancelled" ]]; then
    echo "ERROR: Expected terminal status Cancelled for declined order, got $FINAL_STATUS." >&2
    exit 6
  fi
  if [[ "$AFTER_ON_HAND" != "$BEFORE_ON_HAND" || "$AFTER_RESERVED" != "$BEFORE_RESERVED" ]]; then
    echo "ERROR: Inventory was not restored after payment decline!" >&2
    exit 6
  fi
  if [[ "$PAYMENT_STATUS" == "CAPTURED" || "$PAYMENT_STATUS" != "DECLINED" ]]; then
    echo "ERROR: Expected payment status DECLINED (no captured charge), got $PAYMENT_STATUS." >&2
    exit 6
  fi
  echo "[$(now_iso)] SUCCESS: Declined order compensated cleanly (Cancelled, stock restored, payment DECLINED)."
else
  if [[ "$FINAL_STATUS" != "Confirmed" ]]; then
    echo "ERROR: Expected terminal status Confirmed, got $FINAL_STATUS." >&2
    exit 6
  fi
  expected_on_hand=$(( BEFORE_ON_HAND - QUANTITY ))
  if [[ "$AFTER_ON_HAND" != "$expected_on_hand" || "$AFTER_RESERVED" != "$BEFORE_RESERVED" ]]; then
    echo "ERROR: Expected onHand=$expected_on_hand and reserved=$BEFORE_RESERVED, got onHand=$AFTER_ON_HAND reserved=$AFTER_RESERVED." >&2
    exit 6
  fi
  if [[ "$PAYMENT_STATUS" != "CAPTURED" ]]; then
    echo "ERROR: Expected payment status CAPTURED, got $PAYMENT_STATUS." >&2
    exit 6
  fi
  echo "[$(now_iso)] SUCCESS: Order confirmed cleanly (Confirmed, stock committed, payment CAPTURED)."
fi
