#!/usr/bin/env bash
set -euo pipefail

# Guarded benchmark fixture reset helper.
# NEVER drops or truncates tables; ONLY resets isolated BENCH-* SKU stock levels
# in a verified local benchmark environment.

CONFIRM="false"
for arg in "$@"; do
  if [[ "$arg" == "--confirm-benchmark-reset" ]]; then
    CONFIRM="true"
  fi
done

if [[ "${FLASHCART_ENV:-}" != "benchmark" ]]; then
  echo "REFUSED: FLASHCART_ENV must be set to 'benchmark' (got '${FLASHCART_ENV:-unset}')." >&2
  exit 1
fi

if [[ "$CONFIRM" != "true" ]]; then
  echo "REFUSED: Pass --confirm-benchmark-reset explicitly to reset benchmark SKU stock." >&2
  exit 1
fi

GATEWAY_URL="${GATEWAY_URL:-http://127.0.0.1:8080}"
INVENTORY_URL="${INVENTORY_URL:-http://127.0.0.1:8084}"

if [[ "$GATEWAY_URL" != http://127.0.0.1* && "$GATEWAY_URL" != http://localhost* ]]; then
  echo "REFUSED: Benchmark reset is restricted strictly to localhost/127.0.0.1 (got $GATEWAY_URL)." >&2
  exit 1
fi

curl -sf -X PUT "$INVENTORY_URL/inventory/BENCH-CHECKOUT-1" \
  -H "Content-Type: application/json" \
  -d '{"onHand": 100000}' >/dev/null

echo "Benchmark stock reset complete for BENCH-CHECKOUT-1 (onHand=100000). Existing dev/seed data untouched."
