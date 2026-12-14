#!/usr/bin/env bash
set -euo pipefail

# Isolated automated test suite for tools/audit/run-consistency-audit.sh.
# Uses an ephemeral postgres:16.16-alpine container initialized with real Flyway
# schemas (never touches flashcart-postgres-1 dev databases).

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
CONTAINER_NAME="flashcart-audit-test-$$"
TMP_DIR="$(mktemp -d)"

cleanup() {
  docker rm -f "$CONTAINER_NAME" >/dev/null 2>&1 || true
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

echo "Starting ephemeral isolated PostgreSQL container ($CONTAINER_NAME)..."
docker run -d --name "$CONTAINER_NAME" \
  -e POSTGRES_USER=postgres \
  -e POSTGRES_PASSWORD=testpass \
  postgres:16.16-alpine >/dev/null

for i in $(seq 1 30); do
  if docker exec "$CONTAINER_NAME" pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1; then
    break
  fi
  sleep 1
done

exec_sql() {
  local db="$1"
  docker exec -i -e PGPASSWORD=testpass "$CONTAINER_NAME" \
    psql -h 127.0.0.1 -U postgres -d "$db" -v ON_ERROR_STOP=1 >/dev/null
}

# Create isolated service databases & apply real Flyway schemas
exec_sql postgres <<'SQL'
CREATE DATABASE inventory_db;
CREATE DATABASE order_db;
CREATE DATABASE payment_db;
SQL

for f in "$REPO_ROOT"/inventory-service/src/main/resources/db/migration/V*.sql; do
  exec_sql inventory_db < "$f"
done
for f in "$REPO_ROOT"/order-service/src/main/resources/db/migration/V*.sql; do
  exec_sql order_db < "$f"
done
for f in "$REPO_ROOT"/payment-service/src/main/resources/db/migration/V*.sql; do
  exec_sql payment_db < "$f"
done

cat > "$TMP_DIR/fixtures.json" <<'JSON'
{
  "hotItem": { "sku": "BENCH-HOT-VALID", "initialStock": 10 }
}
JSON

# ---------------------------------------------------------------------------
# SUITE A: Valid fixtures (must PASS all 8/8 rules, exit 0)
# ---------------------------------------------------------------------------
echo "=== Suite A: Seeding valid fixtures ==="
FP="aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

exec_sql inventory_db <<SQL
INSERT INTO stock_item (sku, on_hand, reserved, version, updated_at)
VALUES ('BENCH-HOT-VALID', 9, 0, 1, NOW());

INSERT INTO reservation (id, order_id, sku, quantity, status, expires_at, created_at, updated_at) VALUES
  ('10000000-0000-0000-0000-000000000001', '11111111-1111-1111-1111-111111111111', 'BENCH-HOT-VALID', 1, 'CONFIRMED', NOW() + INTERVAL '15 minutes', NOW(), NOW()),
  ('10000000-0000-0000-0000-000000000002', '22222222-2222-2222-2222-222222222222', 'BENCH-HOT-VALID', 1, 'RELEASED',  NOW() + INTERVAL '15 minutes', NOW(), NOW()),
  ('10000000-0000-0000-0000-000000000003', '33333333-3333-3333-3333-333333333333', 'BENCH-HOT-VALID', 1, 'RELEASED',  NOW() + INTERVAL '15 minutes', NOW(), NOW());
SQL

exec_sql order_db <<SQL
INSERT INTO orders (id, user_id, status, total_cents, currency, version, created_at, updated_at) VALUES
  ('11111111-1111-1111-1111-111111111111', 'bench-valid-1', 'CONFIRMED', 2500, 'USD', 1, NOW(), NOW()),
  ('22222222-2222-2222-2222-222222222222', 'bench-valid-2', 'CANCELLED', 2500, 'USD', 1, NOW(), NOW()),
  ('33333333-3333-3333-3333-333333333333', 'bench-valid-3', 'CANCELLED', 2500, 'USD', 1, NOW(), NOW());

INSERT INTO order_item (id, order_id, product_id, sku, name_snapshot, unit_price_cents, quantity, line_total_cents) VALUES
  ('20000000-0000-0000-0000-000000000001', '11111111-1111-1111-1111-111111111111', '90000000-0000-0000-0000-000000000001', 'BENCH-HOT-VALID', 'Valid Item', 2500, 1, 2500),
  ('20000000-0000-0000-0000-000000000002', '22222222-2222-2222-2222-222222222222', '90000000-0000-0000-0000-000000000001', 'BENCH-HOT-VALID', 'Valid Item', 2500, 1, 2500),
  ('20000000-0000-0000-0000-000000000003', '33333333-3333-3333-3333-333333333333', '90000000-0000-0000-0000-000000000001', 'BENCH-HOT-VALID', 'Valid Item', 2500, 1, 2500);

INSERT INTO saga_state (order_id, current_step, status, correlation_id, retry_count, max_retries, version, created_at, updated_at) VALUES
  ('11111111-1111-1111-1111-111111111111', 'COMPLETED',   'COMPLETED', '11111111-1111-1111-1111-111111111111', 0, 3, 1, NOW(), NOW()),
  ('22222222-2222-2222-2222-222222222222', 'COMPENSATED', 'FAILED',    '22222222-2222-2222-2222-222222222222', 0, 3, 1, NOW(), NOW()),
  ('33333333-3333-3333-3333-333333333333', 'COMPENSATED', 'FAILED',    '33333333-3333-3333-3333-333333333333', 0, 3, 1, NOW(), NOW());
SQL

exec_sql payment_db <<SQL
INSERT INTO payment (id, order_id, amount_cents, currency, status, gateway_ref, gateway_idempotency_key, idempotency_key, request_fingerprint, attempts, version, created_at, updated_at) VALUES
  ('30000000-0000-0000-0000-000000000001', '11111111-1111-1111-1111-111111111111', 2500, 'USD', 'CAPTURED', 'gw-ref-1', 'gw-k-1', 'id-k-1', '$FP', 1, 1, NOW(), NOW()),
  ('30000000-0000-0000-0000-000000000002', '22222222-2222-2222-2222-222222222222', 2500, 'USD', 'DECLINED', 'gw-ref-2', 'gw-k-2', 'id-k-2', '$FP', 1, 1, NOW(), NOW()),
  ('30000000-0000-0000-0000-000000000003', '33333333-3333-3333-3333-333333333333', 2500, 'USD', 'REFUNDED', 'gw-ref-3', 'gw-k-3', 'id-k-3', '$FP', 1, 1, NOW(), NOW());

INSERT INTO payment_refund (id, payment_id, order_id, amount_cents, currency, status, idempotency_key, gateway_idempotency_key, gateway_refund_ref, request_fingerprint, attempts, version, created_at, updated_at) VALUES
  ('40000000-0000-0000-0000-000000000003', '30000000-0000-0000-0000-000000000003', '33333333-3333-3333-3333-333333333333', 2500, 'USD', 'COMPLETED', 'ref-id-3', 'ref-gw-3', 'gw-refund-3', '$FP', 1, 1, NOW(), NOW());

INSERT INTO sim_gateway_charge (idempotency_key, gateway_ref, order_id, amount_cents, currency, status, request_fingerprint, http_attempts, created_at, updated_at) VALUES
  ('gw-k-1', 'gw-ref-1', '11111111-1111-1111-1111-111111111111', 2500, 'USD', 'CAPTURED', '$FP', 1, NOW(), NOW()),
  ('gw-k-3', 'gw-ref-3', '33333333-3333-3333-3333-333333333333', 2500, 'USD', 'CAPTURED', '$FP', 1, NOW(), NOW());

INSERT INTO sim_gateway_refund (idempotency_key, gateway_refund_ref, charge_gateway_ref, amount_cents, currency, status, request_fingerprint, http_attempts, created_at, updated_at) VALUES
  ('ref-gw-3', 'gw-refund-3', 'gw-ref-3', 2500, 'USD', 'COMPLETED', '$FP', 1, NOW(), NOW());
SQL

set +e
OUT_A="$(FORCE_DOCKER_PSQL=true POSTGRES_CONTAINER="$CONTAINER_NAME" \
  INVENTORY_DB_USER=postgres INVENTORY_DB_PASSWORD=testpass \
  ORDER_DB_USER=postgres ORDER_DB_PASSWORD=testpass \
  PAYMENT_DB_USER=postgres PAYMENT_DB_PASSWORD=testpass \
  "$SCRIPT_DIR/run-consistency-audit.sh" --user-prefix bench- --fixtures-file "$TMP_DIR/fixtures.json" --drain-timeout 0 2>&1)"
RC_A=$?
set -e
echo "$OUT_A"
if [[ "$RC_A" != "0" ]]; then
  echo "TEST FAILURE: Suite A expected exit 0, got $RC_A" >&2
  exit 1
fi
echo "Suite A PASSED (exit=$RC_A)."

# ---------------------------------------------------------------------------
# SUITE B: Deliberately inconsistent fixtures (must FAIL all 8/8 rules, exit 2)
# ---------------------------------------------------------------------------
echo ""
echo "=== Suite B: Injecting deliberate inconsistencies across all 8 rules ==="

exec_sql inventory_db <<SQL
-- Rule 1 violation (drop check constraint only in ephemeral test DB to test audit detection)
ALTER TABLE stock_item DROP CONSTRAINT chk_stock_item_reserved_lte_on_hand;
INSERT INTO stock_item (sku, on_hand, reserved, version, updated_at)
VALUES ('SKU-BAD-BOUNDS', 5, 7, 1, NOW());

-- Rule 2 violation (reserved=3 with 0 HELD reservations)
INSERT INTO stock_item (sku, on_hand, reserved, version, updated_at)
VALUES ('SKU-RESERVED-DRIFT', 10, 3, 1, NOW());

-- Rule 3 violation (stock conservation drift: on_hand 9->8 with no additional confirmed qty)
UPDATE stock_item SET on_hand = 8 WHERE sku = 'BENCH-HOT-VALID';

-- Rule 5 + Rule 7 violation (CANCELLED order 5555... still retains an overdue HELD reservation)
INSERT INTO stock_item (sku, on_hand, reserved, version, updated_at)
VALUES ('SKU-RETAINED', 10, 1, 1, NOW());
INSERT INTO reservation (id, order_id, sku, quantity, status, expires_at, created_at, updated_at)
VALUES ('10000000-0000-0000-0000-000000000005', '55555555-5555-5555-5555-555555555555', 'SKU-RETAINED', 1, 'HELD', NOW() - INTERVAL '1 hour', NOW() - INTERVAL '2 hours', NOW());
SQL

exec_sql order_db <<SQL
-- Rule 4 violation: CONFIRMED order with wrong payment amount and missing confirmed stock
INSERT INTO orders (id, user_id, status, total_cents, currency, version, created_at, updated_at) VALUES
  ('44444444-4444-4444-4444-444444444444', 'bench-bad-4', 'CONFIRMED', 2500, 'USD', 1, NOW(), NOW()),
  ('55555555-5555-5555-5555-555555555555', 'bench-bad-5', 'CANCELLED', 2500, 'USD', 1, NOW(), NOW()),
  ('66666666-6666-6666-6666-666666666666', 'bench-bad-6', 'PENDING',   2500, 'USD', 1, NOW() - INTERVAL '25 minutes', NOW() - INTERVAL '25 minutes');

INSERT INTO order_item (id, order_id, product_id, sku, name_snapshot, unit_price_cents, quantity, line_total_cents) VALUES
  ('20000000-0000-0000-0000-000000000004', '44444444-4444-4444-4444-444444444444', '90000000-0000-0000-0000-000000000001', 'BENCH-HOT-VALID', 'Valid Item', 2500, 1, 2500),
  ('20000000-0000-0000-0000-000000000005', '55555555-5555-5555-5555-555555555555', '90000000-0000-0000-0000-000000000002', 'SKU-RETAINED',    'Retained',   2500, 1, 2500);

-- Rule 8 violation: MANUAL_INTERVENTION Saga + >10m PENDING order
INSERT INTO saga_state (order_id, current_step, status, correlation_id, retry_count, max_retries, version, created_at, updated_at) VALUES
  ('66666666-6666-6666-6666-666666666666', 'MANUAL_INTERVENTION', 'MANUAL_INTERVENTION', '66666666-6666-6666-6666-666666666666', 3, 3, 1, NOW() - INTERVAL '25 minutes', NOW() - INTERVAL '25 minutes');
SQL

exec_sql payment_db <<SQL
-- Rule 4 violation: wrong payment amount (9999 vs 2500) for CONFIRMED order 4444...
-- Rule 5 violation: uncompensated CAPTURED charge for CANCELLED order 5555...
INSERT INTO payment (id, order_id, amount_cents, currency, status, gateway_ref, gateway_idempotency_key, idempotency_key, request_fingerprint, attempts, version, created_at, updated_at) VALUES
  ('30000000-0000-0000-0000-000000000004', '44444444-4444-4444-4444-444444444444', 9999, 'USD', 'CAPTURED', 'gw-ref-4', 'gw-k-4', 'id-k-4', '$FP', 1, 1, NOW(), NOW()),
  ('30000000-0000-0000-0000-000000000005', '55555555-5555-5555-5555-555555555555', 2500, 'USD', 'CAPTURED', 'gw-ref-5', 'gw-k-5', 'id-k-5', '$FP', 1, 1, NOW(), NOW());

-- Rule 6 violation: duplicate CAPTURED charge for the same order_id in sim_gateway_charge
INSERT INTO sim_gateway_charge (idempotency_key, gateway_ref, order_id, amount_cents, currency, status, request_fingerprint, http_attempts, created_at, updated_at) VALUES
  ('gw-dup-a', 'gw-dup-ref-a', '44444444-4444-4444-4444-444444444444', 2500, 'USD', 'CAPTURED', '$FP', 1, NOW(), NOW()),
  ('gw-dup-b', 'gw-dup-ref-b', '44444444-4444-4444-4444-444444444444', 2500, 'USD', 'CAPTURED', '$FP', 1, NOW(), NOW());
SQL

set +e
OUT_B="$(FORCE_DOCKER_PSQL=true POSTGRES_CONTAINER="$CONTAINER_NAME" \
  INVENTORY_DB_USER=postgres INVENTORY_DB_PASSWORD=testpass \
  ORDER_DB_USER=postgres ORDER_DB_PASSWORD=testpass \
  PAYMENT_DB_USER=postgres PAYMENT_DB_PASSWORD=testpass \
  "$SCRIPT_DIR/run-consistency-audit.sh" --user-prefix bench- --fixtures-file "$TMP_DIR/fixtures.json" --drain-timeout 0 2>&1)"
RC_B=$?
set -e
echo "$OUT_B"

if [[ "$RC_B" != "2" ]]; then
  echo "TEST FAILURE: Suite B expected exit 2, got $RC_B" >&2
  exit 1
fi
FAIL_COUNT="$(echo "$OUT_B" | grep -c '^FAIL |' || true)"
if [[ "$FAIL_COUNT" != "8" ]]; then
  echo "TEST FAILURE: Suite B expected all 8 rules to report FAIL, got $FAIL_COUNT" >&2
  exit 1
fi

echo ""
echo "ALL ISOLATED AUDIT TESTS PASSED (Suite A: 8/8 PASS exit 0; Suite B: 8/8 FAIL detected exit 2)."
