#!/usr/bin/env bash
set -euo pipefail

# Idempotent realistic storefront catalog seeder for FlashCart on kind-flashcart-local.
# Preserves all existing data (K8S-DEMO-001, DEMO-* fixtures, existing orders).

CLUSTER_NAME="${CLUSTER_NAME:-flashcart-local}"
EXPECTED_CONTEXT="kind-${CLUSTER_NAME}"
NAMESPACE="flashcart"
INGRESS_URL="${INGRESS_URL:-http://127.0.0.1:8080}"

CURRENT_CONTEXT="$(kubectl config current-context 2>/dev/null || true)"
if [[ "$CURRENT_CONTEXT" != "$EXPECTED_CONTEXT" ]]; then
  echo "ERROR: kubectl context is '${CURRENT_CONTEXT}', expected '${EXPECTED_CONTEXT}'." >&2
  exit 1
fi

PF_PID=""
cleanup() { [[ -n "$PF_PID" ]] && kill "$PF_PID" 2>/dev/null || true; }
trap cleanup EXIT

kubectl port-forward -n "$NAMESPACE" svc/inventory-service 18084:8084 >/tmp/fc-seed-inv.log 2>&1 &
PF_PID=$!
for _ in $(seq 1 20); do
  if curl -sf http://127.0.0.1:18084/actuator/health/readiness >/dev/null 2>&1; then break; fi
  sleep 0.5
done

ensure_category() {
  local name="$1"
  local slug="$2"
  local existing
  existing="$(curl -sf "${INGRESS_URL}/api/catalog/categories" | jq -r --arg name "$name" '.[]? | select(.name == $name) | .id' | head -n1)"
  if [[ -n "$existing" && "$existing" != "null" ]]; then
    echo "$existing"
    return
  fi
  curl -sf -X POST "${INGRESS_URL}/api/catalog/categories" \
    -H "Content-Type: application/json" \
    -H "Idempotency-Key: seed-cat-${slug}" \
    -d "$(jq -n --arg name "$name" --arg slug "$slug" '{name:$name, slug:$slug}')" | jq -r '.id'
}

ensure_product() {
  local sku="$1"
  local name="$2"
  local desc="$3"
  local price_cents="$4"
  local cat_id="$5"
  local stock="$6"

  curl -sS -o /dev/null -X POST "${INGRESS_URL}/api/catalog/products" \
    -H "Content-Type: application/json" \
    -H "Idempotency-Key: seed-prod-${sku}" \
    -d "$(jq -n --arg sku "$sku" --arg name "$name" --arg desc "$desc" \
      --argjson price "$price_cents" --arg cat "$cat_id" \
      '{sku:$sku, name:$name, description:$desc, priceCents:$price, currency:"USD", categoryId:$cat}')"

  curl -sf -X PUT "http://127.0.0.1:18084/inventory/${sku}" \
    -H "Content-Type: application/json" \
    -d "{\"onHand\": ${stock}}" >/dev/null
  echo "  Seeded ${sku} (${name}, ${price_cents}c, stock=${stock})"
}

echo "Seeding 4 realistic storefront categories..."
CAT_AUDIO="$(ensure_category "Audio & Headphones" "audio-headphones")"
CAT_KEYS="$(ensure_category "Keyboards & Input" "keyboards-input")"
CAT_DISP="$(ensure_category "Displays & Monitors" "displays-monitors")"
CAT_WORK="$(ensure_category "Workspace & Power" "workspace-power")"

echo "Seeding 12 realistic storefront products..."
ensure_product "FC-AUD-101" "Studio ANC Wireless Headphones" "Over-ear active noise cancellation with 40-hour battery and lossless USB-C audio." 24900 "$CAT_AUDIO" 45
ensure_product "FC-AUD-102" "Acoustic Pro Studio Monitors" "Near-field 5-inch reference speakers tuned for flat mixing and crisp vocal clarity." 31900 "$CAT_AUDIO" 30
ensure_product "FC-AUD-103" "Pulse True Wireless Earbuds" "Compact spatial-audio earbuds with adaptive transparency and wireless charging case." 14900 "$CAT_AUDIO" 60

ensure_product "FC-KEY-201" "Tactile 75% Mechanical Keyboard" "Gasket-mounted aluminum keyboard with hot-swappable tactile switches and PBT keycaps." 16900 "$CAT_KEYS" 50
ensure_product "FC-KEY-202" "Precision Ergonomic Wireless Mouse" "8000 DPI optical sensor, magnetic MagSpeed scroll wheel, and multi-device Bluetooth." 9900 "$CAT_KEYS" 75
ensure_product "FC-KEY-203" "Low-Profile Split Developer Keyboard" "Tentable ergonomic split layout with QMK/VIA programmable layers for long coding sessions." 22900 "$CAT_KEYS" 25

ensure_product "FC-MON-301" "27-Inch 4K USB-C Reference Display" "IPS Black 4K UHD panel with 98% DCI-P3 color accuracy and 90W single-cable USB-C power." 44900 "$CAT_DISP" 20
ensure_product "FC-MON-302" "34-Inch Ultrawide Curved Monitor" "WQHD 144Hz curved display built for side-by-side code editors, terminals, and dashboards." 57900 "$CAT_DISP" 18
ensure_product "FC-MON-303" "15.6-Inch Portable OLED Monitor" "Ultra-thin travel display with USB-C pass-through and magnetic folio stand." 28900 "$CAT_DISP" 35

ensure_product "FC-WRK-401" "Thunderbolt 4 14-Port Pro Dock" "Dual 4K60 display output, 2.5GbE Ethernet, UHS-II SD slot, and 96W host charging." 21900 "$CAT_WORK" 40
ensure_product "FC-WRK-402" "140W GaN 4-Port Fast Charger" "Compact gallium nitride desktop power brick supporting PD 3.1 laptops and accessories." 8900 "$CAT_WORK" 80
ensure_product "FC-WRK-403" "CNC Aluminum Dual Monitor Arm" "Gas-spring articulating VESA mount with integrated cable management channels." 12900 "$CAT_WORK" 55

echo "Waiting 3s for catalog outbox -> Kafka -> Elasticsearch indexing..."
sleep 3
echo "Total indexed products: $(curl -sf "${INGRESS_URL}/api/search?size=50" | jq '.totalElements')"
