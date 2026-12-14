# Phase 11.4 — Cross-Service Consistency Audit (`tools/audit/`)

**Status:** Completed (Verified via isolated Suite A `8/8 PASS` exit `0`, Suite B `8/8 FAIL` exit `2`, and live read-only audit of 26 benchmark orders `8/8 PASS`)  
**Scope:** `tools/audit/consistency.sql`, `tools/audit/run-consistency-audit.sh`, `tools/audit/test-consistency-audit.sh`, and `tools/audit/README.md`

---

## 1. Why an Offline Read-Only Cross-Service Audit?

FlashCart enforces strict **database-per-service isolation**: `order-service`, `inventory-service`, and `payment-service` each own a separate PostgreSQL database (`order_db`, `inventory_db`, `payment_db`) and never query each other's tables at runtime. Under high contention (e.g., 500 concurrent orders competing for 100 units) or crash/compensation scenarios, we still need an **operator-facing verification tool** that proves global financial and inventory invariants hold after Sagas drain—without violating service isolation in application code.

---

## 2. Architecture & Read-Only Isolation

- **No cross-service application DB access:** The audit lives strictly under `tools/audit/` as operator SQL + shell/Python tooling.
- **Three separate read-only connections:** `run-consistency-audit.sh` connects independently to `inventory_db` (`INVENTORY_DB_USER`), `order_db` (`ORDER_DB_USER`), and `payment_db` (`PAYMENT_DB_USER`), enforcing `PGOPTIONS='-c default_transaction_read_only=on'` on every query.
- **Benchmark scoping & Saga drain:**
  - Defaults to reconciling benchmark records (`--user-prefix bench-`, `--sku-prefix BENCH-`) and reads `hotItem.sku` / `hotItem.initialStock` from `--fixtures-file tools/load/.fixtures.json` (optional `--all` mode audits all records).
  - Supports `--drain-timeout 30` (read-only poll of `saga_state` until scoped in-flight Sagas reach terminal state before asserting cross-service invariants).
  - Supports `--adjustments-file <json>` (optional recorded manual stock adjustments `{"SKU": delta}`) for exact stock-conservation reconciliation.
- **Portable `psql` execution:** Uses local `psql` when installed, automatically falling back to `docker exec -i flashcart-postgres-1 psql` (or configurable `POSTGRES_CONTAINER`).

---

## 3. Audit Rules (`tools/audit/consistency.sql` + Cross-DB Reconciliation)

Every rule prints `PASS` or `FAIL`, exact discrepancy counts, and sample violating IDs/SKUs. Any `FAIL` causes a **nonzero exit code (`2`)**.

| Rule # | Scope / DB | Invariant Verified | Failure Evidence Printed |
| :--- | :--- | :--- | :--- |
| **1** | `inventory_db` | `0 <= reserved <= on_hand` and `on_hand >= 0` for every SKU in `stock_item`. | Count + violating `sku`, `on_hand`, `reserved`. |
| **2** | `inventory_db` | `stock_item.reserved == COALESCE(SUM(reservation.quantity WHERE status = 'HELD'), 0)` per SKU. | Count + mismatched `sku`, `reserved`, `sum_held`. |
| **3** | `inventory_db` + fixtures | Stock conservation: `on_hand + SUM(CONFIRMED reservation qty) == initial_stock + recorded_adjustments` for benchmark SKUs with known baseline. | Count + `sku`, `expected_on_hand`, `actual_on_hand`, `confirmed_qty`. |
| **4** | `order_db` x `inventory_db` x `payment_db` | Every scoped `CONFIRMED` order has matching `CONFIRMED` inventory reservations for every `(order_id, sku, quantity)` **and** a `CAPTURED` payment matching `amount_cents == total_cents` and `currency`. | Count + violating `order_id` and exact mismatch reason. |
| **5** | `order_db` x `inventory_db` x `payment_db` | Every scoped terminal unsuccessful order (`CANCELLED` / `FAILED`) retains **zero** `HELD`/`CONFIRMED` reservations and **zero** uncompensated `CAPTURED` payments. | Count + violating `order_id`, retained reservation/payment status. |
| **6** | `payment_db` | No duplicate financial effects: at most 1 `CAPTURED` row per `order_id` in `sim_gateway_charge`, at most 1 `COMPLETED` refund per `charge_gateway_ref` in `sim_gateway_refund`, and consistent `payment.status = 'REFUNDED'` <-> `payment_refund.status = 'COMPLETED'`. | Count + duplicate `order_id` / `charge_gateway_ref` / inconsistent `payment_id`. |
| **7** | `inventory_db` | Overdue `HELD` reservations (`status = 'HELD' AND expires_at < NOW()`). | Count + overdue `reservation.id`, `order_id`, `sku`, `expires_at`. |
| **8** | `order_db` | Unresolved Sagas (`MANUAL_INTERVENTION` or nonterminal after drain) and nonterminal orders older than 10 minutes (`status NOT IN ('CONFIRMED','CANCELLED','FAILED') AND created_at < NOW() - INTERVAL '10 minutes'`). | Count + `order_id`, `status`, `saga_status`, `created_at`. |

---

## 4. File List

### Added Files
1. `tools/audit/consistency.sql` — documented, reusable read-only SQL queries organized by service database (`inventory_db`, `order_db`, `payment_db`), runnable directly with `psql` or via the wrapper.
2. `tools/audit/run-consistency-audit.sh` — read-only cross-service audit wrapper:
   - opens 3 separate read-only connections (`default_transaction_read_only=on`),
   - optionally drains scoped Sagas,
   - evaluates all 8 rules, prints a structured `PASS`/`FAIL` report with discrepancy IDs/counts, and exits `0` (all pass) or `2` (any failure).
3. `tools/audit/test-consistency-audit.sh` — isolated automated test script using an **ephemeral `postgres:16.16-alpine` container** (initialized with the real Flyway SQL migrations for `inventory_db`, `order_db`, `payment_db`, and removed automatically on exit):
   - **Suite A (Valid fixtures):** confirmed order + declined/cancelled compensated order + refunded order + accurate stock conservation -> asserts **all 8 rules `PASS`** and exit code `0`.
   - **Suite B (Deliberately inconsistent fixtures):** injects violations for every rule (broken `reserved != SUM(HELD)`, stock conservation drift, `CONFIRMED` order with mismatched payment amount, `CANCELLED` order retaining `HELD` stock + uncompensated `CAPTURED` charge, duplicate `CAPTURED` gateway charge, overdue `HELD` reservation, `MANUAL_INTERVENTION` Saga, and >10m stale nonterminal order) -> asserts **each violated rule reports `FAIL` with exact IDs** and exit code `2`.
4. `tools/audit/README.md` — usage, read-only guarantees, options, and sample output.

---

## 5. Verification Plan

1. **Syntax check:** `bash -n tools/audit/*.sh`.
2. **Isolated fixture test suite:** Run `tools/audit/test-consistency-audit.sh` against an ephemeral `postgres:16.16-alpine` container (never touching local `flashcart-postgres-1` dev data) and verify both Suite A (`PASS`, exit `0`) and Suite B (`FAIL` on every injected discrepancy, exit `2`).
3. **Live read-only audit against local dev databases:** Run `tools/audit/run-consistency-audit.sh --user-prefix bench- --fixtures-file tools/load/.fixtures.json` against the existing local databases from our Prompt 11.3 smoke run and report actual per-rule `PASS`/`FAIL` output.
