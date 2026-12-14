-- ============================================================================
-- FlashCart Cross-Service Consistency Audit SQL Reference
-- ============================================================================
-- IMPORTANT: Each section below targets its OWN service-owned PostgreSQL
-- database via a separate read-only session:
--   PGOPTIONS='-c default_transaction_read_only=on'
--
-- Never execute cross-service database queries from application services.
-- Use tools/audit/run-consistency-audit.sh to run all single-DB and
-- cross-service reconciliation checks together with PASS/FAIL reporting.
-- ============================================================================

-- ----------------------------------------------------------------------------
-- [DATABASE: inventory_db]
-- ----------------------------------------------------------------------------

-- Rule 1: 0 <= reserved <= on_hand and on_hand >= 0 for every SKU
-- (Expected: 0 rows)
SELECT sku, on_hand, reserved
FROM stock_item
WHERE on_hand < 0
   OR reserved < 0
   OR reserved > on_hand
ORDER BY sku;

-- Rule 2: stock_item.reserved == COALESCE(SUM(HELD reservation quantities), 0)
-- (Expected: 0 rows)
SELECT s.sku,
       s.reserved,
       COALESCE(SUM(r.quantity) FILTER (WHERE r.status = 'HELD'), 0) AS sum_held
FROM stock_item s
LEFT JOIN reservation r ON r.sku = s.sku
GROUP BY s.sku, s.reserved
HAVING s.reserved <> COALESCE(SUM(r.quantity) FILTER (WHERE r.status = 'HELD'), 0)
ORDER BY s.sku;

-- Rule 7: Overdue HELD reservations (expires_at < NOW())
-- (Expected: 0 rows)
SELECT id, order_id, sku, quantity, expires_at
FROM reservation
WHERE status = 'HELD'
  AND expires_at < NOW()
ORDER BY expires_at ASC, id ASC;

-- Stock conservation inputs per SKU (joined in-memory with fixture initialStock + adjustments)
SELECT s.sku,
       s.on_hand,
       s.reserved,
       COALESCE(SUM(r.quantity) FILTER (WHERE r.status = 'CONFIRMED'), 0) AS sum_confirmed
FROM stock_item s
LEFT JOIN reservation r ON r.sku = s.sku
GROUP BY s.sku, s.on_hand, s.reserved
ORDER BY s.sku;

-- ----------------------------------------------------------------------------
-- [DATABASE: payment_db]
-- ----------------------------------------------------------------------------

-- Rule 6a: Duplicate CAPTURED charges per order_id in sim_gateway_charge
-- (Expected: 0 rows)
SELECT order_id, COUNT(*) AS captured_count
FROM sim_gateway_charge
WHERE status = 'CAPTURED'
GROUP BY order_id
HAVING COUNT(*) > 1
ORDER BY order_id;

-- Rule 6b: Duplicate COMPLETED refunds per charge_gateway_ref in sim_gateway_refund
-- (Expected: 0 rows)
SELECT charge_gateway_ref, COUNT(*) AS completed_refund_count
FROM sim_gateway_refund
WHERE status = 'COMPLETED'
GROUP BY charge_gateway_ref
HAVING COUNT(*) > 1
ORDER BY charge_gateway_ref;

-- Rule 6c: Inconsistent payment <-> payment_refund state
-- (Expected: 0 rows)
SELECT p.id AS payment_id,
       p.order_id,
       p.status AS payment_status,
       COALESCE(r.status, 'NONE') AS refund_status
FROM payment p
LEFT JOIN payment_refund r ON r.payment_id = p.id
WHERE (p.status = 'REFUNDED' AND (r.status IS NULL OR r.status <> 'COMPLETED'))
   OR (r.status = 'COMPLETED' AND p.status = 'CAPTURED')
ORDER BY p.order_id;

-- ----------------------------------------------------------------------------
-- [DATABASE: order_db]
-- ----------------------------------------------------------------------------

-- Rule 8a: Unresolved Sagas (MANUAL_INTERVENTION or nonterminal after drain)
-- (Expected: 0 rows after Saga drain)
SELECT s.order_id, s.status AS saga_status, s.current_step, s.updated_at
FROM saga_state s
JOIN orders o ON o.id = s.order_id
WHERE s.status NOT IN ('COMPLETED', 'FAILED')
ORDER BY s.updated_at ASC, s.order_id ASC;

-- Rule 8b: Nonterminal orders older than 10 minutes
-- (Expected: 0 rows)
SELECT id AS order_id, user_id, status, created_at
FROM orders
WHERE status NOT IN ('CONFIRMED', 'CANCELLED', 'FAILED')
  AND created_at < NOW() - INTERVAL '10 minutes'
ORDER BY created_at ASC, id ASC;
