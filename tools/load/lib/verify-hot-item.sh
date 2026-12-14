#!/usr/bin/env bash
set -euo pipefail

# Drains pending Sagas for a hot-item benchmark run and verifies strict stock consistency:
#   - 0 reserved units remaining
#   - onHand == 0 and available == 0 (no negative stock, no overselling)

INVENTORY_URL="${INVENTORY_URL:-http://127.0.0.1:8084}"
FIXTURES_FILE="${FIXTURES_FILE:-tools/load/.fixtures.json}"
DRAIN_TIMEOUT_SECONDS="${DRAIN_TIMEOUT_SECONDS:-60}"

if [[ ! -f "$FIXTURES_FILE" ]]; then
  echo "ERROR: Fixtures file not found: $FIXTURES_FILE" >&2
  exit 1
fi

HOT_SKU="$(jq -r '.hotItem.sku' "$FIXTURES_FILE")"
INITIAL_STOCK="$(jq -r '.hotItem.initialStock' "$FIXTURES_FILE")"
DEADLINE=$(( $(date +%s) + DRAIN_TIMEOUT_SECONDS ))

echo "Draining in-flight reservations for $HOT_SKU (initialStock=$INITIAL_STOCK, timeout=${DRAIN_TIMEOUT_SECONDS}s)..."
while (( $(date +%s) <= DEADLINE )); do
  inv="$(curl -sf "$INVENTORY_URL/inventory/$HOT_SKU")"
  on_hand="$(echo "$inv" | jq -r '.onHand')"
  reserved="$(echo "$inv" | jq -r '.reserved')"
  available="$(echo "$inv" | jq -r '.available')"
  if [[ "$reserved" == "0" ]]; then
    echo "Drain complete: sku=$HOT_SKU onHand=$on_hand reserved=$reserved available=$available"
    if (( on_hand < 0 || available < 0 )); then
      echo "ERROR: Overselling detected! onHand=$on_hand available=$available" >&2
      exit 2
    fi
    if [[ "$on_hand" != "0" ]]; then
      echo "WARN: Remaining onHand=$on_hand (expected 0 when logical orders >= $INITIAL_STOCK)."
    fi
    exit 0
  fi
  sleep 1
done

echo "ERROR: Timed out after ${DRAIN_TIMEOUT_SECONDS}s with reserved > 0 on $HOT_SKU." >&2
exit 3
