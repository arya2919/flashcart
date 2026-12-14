#!/usr/bin/env bash
set -euo pipefail

# FlashCart Read-Only Cross-Service Consistency Audit Wrapper
# Connects independently to inventory_db, order_db, and payment_db using
# default_transaction_read_only=on, drains scoped Sagas, evaluates all 8 rules,
# prints PASS/FAIL with discrepancy IDs/counts, and exits nonzero (2) on any failure.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

if [[ "${SKIP_DOTENV:-false}" != "true" && -f "$REPO_ROOT/.env" ]]; then
  while IFS='=' read -r k v; do
    [[ -z "$k" || "$k" == \#* ]] && continue
    if [[ -z "${!k+x}" ]]; then
      export "$k=$v"
    fi
  done < "$REPO_ROOT/.env"
fi

POSTGRES_HOST="${POSTGRES_HOST:-127.0.0.1}"
POSTGRES_PORT="${POSTGRES_PORT:-5436}"
POSTGRES_CONTAINER="${POSTGRES_CONTAINER:-flashcart-postgres-1}"

INVENTORY_DB_NAME="${INVENTORY_DB_NAME:-inventory_db}"
INVENTORY_DB_USER="${INVENTORY_DB_USER:-inventory_user}"
INVENTORY_DB_PASSWORD="${INVENTORY_DB_PASSWORD:-}"

ORDER_DB_NAME="${ORDER_DB_NAME:-order_db}"
ORDER_DB_USER="${ORDER_DB_USER:-order_user}"
ORDER_DB_PASSWORD="${ORDER_DB_PASSWORD:-}"

PAYMENT_DB_NAME="${PAYMENT_DB_NAME:-payment_db}"
PAYMENT_DB_USER="${PAYMENT_DB_USER:-payment_user}"
PAYMENT_DB_PASSWORD="${PAYMENT_DB_PASSWORD:-}"

USER_PREFIX="bench-"
SKU_PREFIX="BENCH-"
AUDIT_ALL="false"
FIXTURES_FILE=""
ADJUSTMENTS_FILE=""
DRAIN_TIMEOUT="30"

usage() {
  cat <<'EOF'
Usage:
  tools/audit/run-consistency-audit.sh [options]

Options:
  --user-prefix <prefix>      Scope order reconciliation to user_id prefix (default: bench-)
  --sku-prefix <prefix>       Scope SKU conservation to prefix (default: BENCH-)
  --all                       Audit all orders (disables user_id prefix filter)
  --fixtures-file <path>      Optional k6 fixtures JSON for hot-item initialStock reconciliation
  --adjustments-file <path>   Optional JSON map {"SKU": delta} of recorded stock adjustments
  --drain-timeout <seconds>   Max seconds to wait for scoped Sagas to drain (default: 30)
  -h, --help                  Show this help
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --user-prefix) USER_PREFIX="$2"; shift 2 ;;
    --sku-prefix) SKU_PREFIX="$2"; shift 2 ;;
    --all) AUDIT_ALL="true"; USER_PREFIX=""; shift ;;
    --fixtures-file) FIXTURES_FILE="$2"; shift 2 ;;
    --adjustments-file) ADJUSTMENTS_FILE="$2"; shift 2 ;;
    --drain-timeout) DRAIN_TIMEOUT="$2"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown option: $1" >&2; usage; exit 1 ;;
  esac
done

for cmd in python3; do
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "ERROR: '$cmd' is required." >&2
    exit 1
  fi
done

USE_DOCKER_PSQL="${FORCE_DOCKER_PSQL:-false}"
if [[ "$USE_DOCKER_PSQL" != "true" ]] && ! command -v psql >/dev/null 2>&1; then
  USE_DOCKER_PSQL="true"
fi

run_ro_query() {
  local db="$1"
  local user="$2"
  local pass="$3"
  local sql="$4"

  if [[ "$USE_DOCKER_PSQL" == "true" ]]; then
    docker exec -i \
      -e PGPASSWORD="$pass" \
      -e PGOPTIONS="-c default_transaction_read_only=on" \
      "$POSTGRES_CONTAINER" \
      psql -h 127.0.0.1 -p 5432 -U "$user" -d "$db" \
      -v ON_ERROR_STOP=1 --csv -t -c "$sql"
  else
    PGPASSWORD="$pass" PGOPTIONS="-c default_transaction_read_only=on" \
      psql -h "$POSTGRES_HOST" -p "$POSTGRES_PORT" -U "$user" -d "$db" \
      -v ON_ERROR_STOP=1 --csv -t -c "$sql"
  fi
}

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

# Escape single quotes for SQL LIKE prefix
SQL_USER_PREFIX="${USER_PREFIX//\'/\'\'}"
if [[ "$AUDIT_ALL" == "true" || -z "$USER_PREFIX" ]]; then
  ORDER_WHERE="TRUE"
else
  ORDER_WHERE="o.user_id LIKE '${SQL_USER_PREFIX}%'"
fi

# Step 0: Drain scoped in-flight Sagas (read-only) before cross-service checks
if (( DRAIN_TIMEOUT > 0 )); then
  deadline=$(( $(date +%s) + DRAIN_TIMEOUT ))
  while (( $(date +%s) <= deadline )); do
    pending="$(run_ro_query "$ORDER_DB_NAME" "$ORDER_DB_USER" "$ORDER_DB_PASSWORD" \
      "SELECT COUNT(*) FROM saga_state s JOIN orders o ON o.id = s.order_id WHERE ${ORDER_WHERE} AND s.status NOT IN ('COMPLETED', 'FAILED', 'MANUAL_INTERVENTION');")"
    pending="${pending//[$'\r\n ']}"
    if [[ "$pending" == "0" ]]; then
      break
    fi
    sleep 1
  done
fi

# Step 1: Collect read-only snapshots from each service-owned database independently
run_ro_query "$INVENTORY_DB_NAME" "$INVENTORY_DB_USER" "$INVENTORY_DB_PASSWORD" \
  "SELECT sku, on_hand, reserved FROM stock_item WHERE on_hand < 0 OR reserved < 0 OR reserved > on_hand ORDER BY sku;" \
  > "$TMP_DIR/r1_stock_bounds.csv"

run_ro_query "$INVENTORY_DB_NAME" "$INVENTORY_DB_USER" "$INVENTORY_DB_PASSWORD" \
  "SELECT s.sku, s.reserved, COALESCE(SUM(r.quantity) FILTER (WHERE r.status = 'HELD'), 0) AS sum_held FROM stock_item s LEFT JOIN reservation r ON r.sku = s.sku GROUP BY s.sku, s.reserved HAVING s.reserved <> COALESCE(SUM(r.quantity) FILTER (WHERE r.status = 'HELD'), 0) ORDER BY s.sku;" \
  > "$TMP_DIR/r2_reserved_held.csv"

run_ro_query "$INVENTORY_DB_NAME" "$INVENTORY_DB_USER" "$INVENTORY_DB_PASSWORD" \
  "SELECT s.sku, s.on_hand, s.reserved, COALESCE(SUM(r.quantity) FILTER (WHERE r.status = 'CONFIRMED'), 0) AS sum_confirmed FROM stock_item s LEFT JOIN reservation r ON r.sku = s.sku GROUP BY s.sku, s.on_hand, s.reserved ORDER BY s.sku;" \
  > "$TMP_DIR/inv_stock_summary.csv"

run_ro_query "$INVENTORY_DB_NAME" "$INVENTORY_DB_USER" "$INVENTORY_DB_PASSWORD" \
  "SELECT order_id, sku, quantity, status FROM reservation ORDER BY order_id, sku;" \
  > "$TMP_DIR/inv_reservations.csv"

run_ro_query "$INVENTORY_DB_NAME" "$INVENTORY_DB_USER" "$INVENTORY_DB_PASSWORD" \
  "SELECT id, order_id, sku, quantity, expires_at FROM reservation WHERE status = 'HELD' AND expires_at < NOW() ORDER BY expires_at ASC, id ASC;" \
  > "$TMP_DIR/r7_overdue_reservations.csv"

run_ro_query "$ORDER_DB_NAME" "$ORDER_DB_USER" "$ORDER_DB_PASSWORD" \
  "SELECT o.id, o.user_id, o.status, o.total_cents, o.currency, o.created_at FROM orders o WHERE ${ORDER_WHERE} ORDER BY o.created_at ASC, o.id ASC;" \
  > "$TMP_DIR/ord_orders.csv"

run_ro_query "$ORDER_DB_NAME" "$ORDER_DB_USER" "$ORDER_DB_PASSWORD" \
  "SELECT oi.order_id, oi.sku, oi.quantity FROM order_item oi JOIN orders o ON o.id = oi.order_id WHERE ${ORDER_WHERE} ORDER BY oi.order_id, oi.sku;" \
  > "$TMP_DIR/ord_items.csv"

run_ro_query "$ORDER_DB_NAME" "$ORDER_DB_USER" "$ORDER_DB_PASSWORD" \
  "SELECT s.order_id, s.status, s.current_step, s.updated_at FROM saga_state s JOIN orders o ON o.id = s.order_id WHERE ${ORDER_WHERE} AND s.status NOT IN ('COMPLETED', 'FAILED') ORDER BY s.updated_at ASC, s.order_id ASC;" \
  > "$TMP_DIR/r8_unresolved_sagas.csv"

run_ro_query "$ORDER_DB_NAME" "$ORDER_DB_USER" "$ORDER_DB_PASSWORD" \
  "SELECT o.id, o.user_id, o.status, o.created_at FROM orders o WHERE ${ORDER_WHERE} AND o.status NOT IN ('CONFIRMED', 'CANCELLED', 'FAILED') AND o.created_at < NOW() - INTERVAL '10 minutes' ORDER BY o.created_at ASC, o.id ASC;" \
  > "$TMP_DIR/r8_stale_orders.csv"

run_ro_query "$PAYMENT_DB_NAME" "$PAYMENT_DB_USER" "$PAYMENT_DB_PASSWORD" \
  "SELECT order_id, amount_cents, currency, status FROM payment ORDER BY order_id;" \
  > "$TMP_DIR/pay_payments.csv"

run_ro_query "$PAYMENT_DB_NAME" "$PAYMENT_DB_USER" "$PAYMENT_DB_PASSWORD" \
  "SELECT order_id, COUNT(*) AS captured_count FROM sim_gateway_charge WHERE status = 'CAPTURED' GROUP BY order_id HAVING COUNT(*) > 1 ORDER BY order_id;" \
  > "$TMP_DIR/r6_dup_charges.csv"

run_ro_query "$PAYMENT_DB_NAME" "$PAYMENT_DB_USER" "$PAYMENT_DB_PASSWORD" \
  "SELECT charge_gateway_ref, COUNT(*) AS refund_count FROM sim_gateway_refund WHERE status = 'COMPLETED' GROUP BY charge_gateway_ref HAVING COUNT(*) > 1 ORDER BY charge_gateway_ref;" \
  > "$TMP_DIR/r6_dup_refunds.csv"

run_ro_query "$PAYMENT_DB_NAME" "$PAYMENT_DB_USER" "$PAYMENT_DB_PASSWORD" \
  "SELECT p.id, p.order_id, p.status, COALESCE(r.status, 'NONE') FROM payment p LEFT JOIN payment_refund r ON r.payment_id = p.id WHERE (p.status = 'REFUNDED' AND (r.status IS NULL OR r.status <> 'COMPLETED')) OR (r.status = 'COMPLETED' AND p.status = 'CAPTURED') ORDER BY p.order_id;" \
  > "$TMP_DIR/r6_refund_mismatch.csv"

# Step 2: Reconcile all 8 rules in-memory (read-only) and print PASS/FAIL summary
python3 - "$TMP_DIR" "$FIXTURES_FILE" "$ADJUSTMENTS_FILE" "$AUDIT_ALL" "$USER_PREFIX" <<'PYEOF'
import csv
import json
import os
import sys
from collections import defaultdict

tmp_dir, fixtures_path, adjustments_path, audit_all, user_prefix = sys.argv[1:6]

def read_csv(name):
    path = os.path.join(tmp_dir, name)
    rows = []
    if not os.path.exists(path):
        return rows
    with open(path, newline='', encoding='utf-8') as f:
        for row in csv.reader(f):
            if row:
                rows.append(row)
    return rows

r1_rows = read_csv("r1_stock_bounds.csv")
r2_rows = read_csv("r2_reserved_held.csv")
r7_rows = read_csv("r7_overdue_reservations.csv")
r8_sagas = read_csv("r8_unresolved_sagas.csv")
r8_stale = read_csv("r8_stale_orders.csv")
r6_dup_charges = read_csv("r6_dup_charges.csv")
r6_dup_refunds = read_csv("r6_dup_refunds.csv")
r6_refund_mismatch = read_csv("r6_refund_mismatch.csv")

stock_summary = {}
for sku, on_hand, reserved, sum_confirmed in read_csv("inv_stock_summary.csv"):
    stock_summary[sku] = {
        "on_hand": int(on_hand),
        "reserved": int(reserved),
        "sum_confirmed": int(sum_confirmed),
    }

reservations_by_order = defaultdict(list)
for order_id, sku, qty, status in read_csv("inv_reservations.csv"):
    reservations_by_order[order_id].append((sku, int(qty), status))

orders = {}
for order_id, user_id, status, total_cents, currency, created_at in read_csv("ord_orders.csv"):
    orders[order_id] = {
        "user_id": user_id,
        "status": status,
        "total_cents": int(total_cents),
        "currency": currency,
        "created_at": created_at,
    }

items_by_order = defaultdict(list)
for order_id, sku, qty in read_csv("ord_items.csv"):
    items_by_order[order_id].append((sku, int(qty)))

payments_by_order = {}
for order_id, amount_cents, currency, status in read_csv("pay_payments.csv"):
    payments_by_order[order_id] = {
        "amount_cents": int(amount_cents),
        "currency": currency,
        "status": status,
    }

# Rule 3: Stock conservation for fixtures with known initialStock + recorded adjustments
r3_issues = []
adjustments = {}
if adjustments_path and os.path.exists(adjustments_path):
    with open(adjustments_path, encoding='utf-8') as f:
        adjustments = json.load(f)

if fixtures_path and os.path.exists(fixtures_path):
    with open(fixtures_path, encoding='utf-8') as f:
        fx = json.load(f)
    hot = fx.get("hotItem")
    if hot and hot.get("sku") and hot.get("initialStock") is not None:
        sku = hot["sku"]
        initial = int(hot["initialStock"])
        adj = int(adjustments.get(sku, 0))
        if sku not in stock_summary:
            r3_issues.append(f"{sku}:missing_in_inventory_db")
        else:
            st = stock_summary[sku]
            expected = initial + adj
            actual = st["on_hand"] + st["sum_confirmed"]
            if actual != expected:
                r3_issues.append(
                    f"{sku}(on_hand={st['on_hand']}+confirmed={st['sum_confirmed']}={actual}!=initial={initial}+adj={adj}={expected})"
                )

# Rule 4: CONFIRMED orders have matching CONFIRMED inventory + CAPTURED payment amount/currency
r4_issues = []
for order_id, o in orders.items():
    if o["status"] != "CONFIRMED":
        continue
    expected_items = {sku: qty for sku, qty in items_by_order.get(order_id, [])}
    confirmed_res = {sku: qty for sku, qty, st in reservations_by_order.get(order_id, []) if st == "CONFIRMED"}
    if expected_items != confirmed_res:
        r4_issues.append(f"{order_id}:inventory_mismatch(expected={expected_items},confirmed={confirmed_res})")
    pay = payments_by_order.get(order_id)
    if not pay:
        r4_issues.append(f"{order_id}:missing_payment")
    elif pay["status"] != "CAPTURED" or pay["amount_cents"] != o["total_cents"] or pay["currency"] != o["currency"]:
        r4_issues.append(
            f"{order_id}:payment_mismatch(order={o['total_cents']}{o['currency']},pay={pay['status']}:{pay['amount_cents']}{pay['currency']})"
        )

# Rule 5: Terminal unsuccessful orders retain no HELD/CONFIRMED stock or uncompensated CAPTURED charges
r5_issues = []
for order_id, o in orders.items():
    if o["status"] not in ("CANCELLED", "FAILED"):
        continue
    bad_res = [(sku, qty, st) for sku, qty, st in reservations_by_order.get(order_id, []) if st in ("HELD", "CONFIRMED")]
    if bad_res:
        r5_issues.append(f"{order_id}:retained_stock({bad_res})")
    pay = payments_by_order.get(order_id)
    if pay and pay["status"] == "CAPTURED":
        r5_issues.append(f"{order_id}:uncompensated_captured_charge({pay['amount_cents']}{pay['currency']})")

r6_issues = (
    [f"dup_charge:{r[0]}(count={r[1]})" for r in r6_dup_charges]
    + [f"dup_refund:{r[0]}(count={r[1]})" for r in r6_dup_refunds]
    + [f"refund_state:{r[1]}(payment={r[2]},refund={r[3]})" for r in r6_refund_mismatch]
)

r8_issues = (
    [f"unresolved_saga:{r[0]}(status={r[1]},step={r[2]})" for r in r8_sagas]
    + [f"stale_order:{r[0]}(status={r[2]},created={r[3]})" for r in r8_stale]
)

rules = [
    ("RULE 1: Stock bounds (0 <= reserved <= on_hand)", [f"{r[0]}(on_hand={r[1]},reserved={r[2]})" for r in r1_rows]),
    ("RULE 2: Reserved equals SUM(HELD reservations)", [f"{r[0]}(reserved={r[1]},sum_held={r[2]})" for r in r2_rows]),
    ("RULE 3: Stock conservation (on_hand + confirmed == initial + adj)", r3_issues),
    ("RULE 4: CONFIRMED orders match CONFIRMED stock & CAPTURED payment", r4_issues),
    ("RULE 5: CANCELLED/FAILED orders retain no HELD stock or CAPTURED charge", r5_issues),
    ("RULE 6: No duplicate financial charges/refunds or ledger mismatch", r6_issues),
    ("RULE 7: No overdue HELD reservations (expires_at < NOW())", [f"{r[0]}(order={r[1]},sku={r[2]})" for r in r7_rows]),
    ("RULE 8: No unresolved Sagas or >10m nonterminal orders", r8_issues),
]

scope_desc = "ALL orders" if audit_all == "true" else f"user_id LIKE '{user_prefix}%' ({len(orders)} orders)"
print(f"=== FlashCart Cross-Service Consistency Audit ({scope_desc}) ===")
failed = 0
for name, issues in rules:
    if not issues:
        print(f"PASS | {name} | discrepancies=0")
    else:
        failed += 1
        sample = ", ".join(issues[:5])
        suffix = f" (+{len(issues) - 5} more)" if len(issues) > 5 else ""
        print(f"FAIL | {name} | discrepancies={len(issues)} | {sample}{suffix}")

print(f"=== Summary: {len(rules) - failed}/{len(rules)} rules PASSED, {failed} FAILED ===")
sys.exit(0 if failed == 0 else 2)
PYEOF
