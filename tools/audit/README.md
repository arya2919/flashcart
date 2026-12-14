# FlashCart Cross-Service Consistency Audit (`tools/audit/`)

Offline, read-only reconciliation tool verifying inventory, order, Saga, and payment invariants across FlashCart's 3 isolated service databases (`inventory_db`, `order_db`, `payment_db`) without adding any cross-service database access to application code.

---

## 1. Read-Only Guarantee

Every query in `run-consistency-audit.sh` opens a separate connection per service database with:
```text
PGOPTIONS='-c default_transaction_read_only=on'
```
and uses each service's own credentials (`INVENTORY_DB_*`, `ORDER_DB_*`, `PAYMENT_DB_*`).

---

## 2. Usage

### Audit Benchmark Records (Default, After Saga Drain)
```bash
tools/audit/run-consistency-audit.sh \
  --user-prefix bench- \
  --fixtures-file tools/load/.fixtures.json \
  --drain-timeout 30
```

### Audit All Local Orders
```bash
tools/audit/run-consistency-audit.sh --all
```

### Run Isolated Valid + Deliberately Inconsistent Test Suite
```bash
tools/audit/test-consistency-audit.sh
```
Spins up an ephemeral `postgres:16.16-alpine` container (bootstrapped with the real Flyway migrations, auto-removed on exit, never touching `flashcart-postgres-1`) and verifies:
- **Suite A (Valid fixtures):** All 8 rules `PASS`, exit code `0`.
- **Suite B (Deliberately inconsistent fixtures):** Every injected discrepancy triggers `FAIL` with exact violating IDs/SKUs, exit code `2`.
