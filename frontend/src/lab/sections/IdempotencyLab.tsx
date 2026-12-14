import { useState } from 'react';
import { searchProducts } from '../../api/catalog';
import { apiClient, GatewayApiClient } from '../../api/client';
import { createOrder, listOrders } from '../../api/orders';
import { isSignedSessionMode } from '../../api/session';
import { ErrorBanner } from '../../components/ErrorBanner';
import { EvidenceBadge } from '../components/EvidenceBadge';
import { LabSectionCard } from '../components/LabSectionCard';
import styles from './LabWidgets.module.css';

interface LiveIdempotencyRun {
  userId: string;
  idempotencyKey: string;
  sku: string;
  attempts: Array<{ attempt: number; httpStatus: number; replayed: boolean; orderId: string }>;
  distinctOrderIds: number;
  backendTotalOrders: number;
  executedAt: string;
}

export function IdempotencyLab() {
  const [running, setRunning] = useState(false);
  const [cooldownUntil, setCooldownUntil] = useState(0);
  const [error, setError] = useState<unknown>(null);
  const [liveRun, setLiveRun] = useState<LiveIdempotencyRun | null>(null);

  const runLiveIdempotency = async () => {
    if (Date.now() < cooldownUntil) {
      return;
    }
    setRunning(true);
    setError(null);
    try {
      const search = await searchProducts({ q: 'Headphones', size: 5 });
      const product = search.items.find((p) => p.status === 'ACTIVE');
      if (!product) {
        throw new Error('No ACTIVE product found in catalog for live idempotency test.');
      }

      const ts = Date.now();
      const signedMode = isSignedSessionMode();
      const userId = signedMode ? 'signed-session' : `lab-idem-${ts}`;
      const idempotencyKey = `lab-idem-key-${ts}`;
      const scopedClient = signedMode ? apiClient : new GatewayApiClient({ getUserId: () => userId });
      const payload = {
        expectedCurrency: product.currency,
        items: [
          {
            productId: product.id,
            quantity: 1,
            expectedUnitPriceCents: product.priceCents,
          },
        ],
      };

      // Bounded 3 sequential requests sharing one Idempotency-Key (well within 2/s burst 5 limit)
      const attempts: LiveIdempotencyRun['attempts'] = [];
      for (let i = 1; i <= 3; i++) {
        const res = await createOrder(payload, idempotencyKey, scopedClient);
        attempts.push({
          attempt: i,
          httpStatus: res.status,
          replayed: res.replayed,
          orderId: res.order.id,
        });
      }

      const ordersPage = await listOrders(0, 20, undefined, scopedClient);
      const distinctOrderIds = new Set(attempts.map((a) => a.orderId)).size;
      const targetOrderId = attempts[0]?.orderId;
      const matchingBackendOrders = signedMode
        ? ordersPage.items.filter((o) => o.id === targetOrderId).length
        : ordersPage.totalElements;

      setLiveRun({
        userId,
        idempotencyKey,
        sku: product.sku,
        attempts,
        distinctOrderIds,
        backendTotalOrders: matchingBackendOrders,
        executedAt: new Date().toISOString(),
      });
      setCooldownUntil(Date.now() + 5_000);
    } catch (err) {
      setError(err);
    } finally {
      setRunning(false);
    }
  };

  return (
    <LabSectionCard
      number={3}
      title="Order Idempotency"
      subtitle="Preventing duplicate orders and double charges when clients retry timed-out or double-clicked checkouts."
      modes={['LIVE', 'RECORDED']}
      problem="Mobile networks drop responses and users double-click Submit. Without server-side idempotency, retrying POST /api/orders creates duplicate orders, double stock deductions, and duplicate credit-card charges."
      solution="POST /api/orders requires a user-scoped Idempotency-Key header persisted atomically with the order, status history, and outbox command inside one PostgreSQL transaction. Matching payloads return HTTP 200 with the original OrderResponse; mismatched payloads return HTTP 409 IDEMPOTENCY_CONFLICT."
      demoSlot={
        <div>
          <div className={styles.actionRow}>
            <button
              type="button"
              className={styles.runBtn}
              disabled={running}
              aria-busy={running}
              onClick={() => void runLiveIdempotency()}
            >
              {running ? 'Sending 3 identical POST /api/orders...' : 'Run LIVE 3x Idempotency Check'}
            </button>
            <EvidenceBadge mode="LIVE" />
            <span className={styles.muted}>
              Bounded 3 requests via public gateway with isolated <code>lab-idem-*</code> user
            </span>
          </div>

          {error !== null && <ErrorBanner error={error} title="Live idempotency run failed" />}

          {liveRun && (
            <div>
              <div className={styles.kpiGrid}>
                <div className={styles.kpi}>
                  <div className={styles.kpiLabel}>Requests Sent</div>
                  <div className={styles.kpiVal}>3</div>
                </div>
                <div className={styles.kpi}>
                  <div className={styles.kpiLabel}>Distinct Order IDs</div>
                  <div className={styles.kpiVal}>{liveRun.distinctOrderIds}</div>
                </div>
                <div className={styles.kpi}>
                  <div className={styles.kpiLabel}>Real Backend Orders</div>
                  <div className={styles.kpiVal}>{liveRun.backendTotalOrders}</div>
                </div>
              </div>
              <div className={styles.tableWrap}>
                <table className={styles.table}>
                  <thead>
                    <tr>
                      <th>Attempt</th>
                      <th>HTTP Status</th>
                      <th>Outcome</th>
                      <th>Order ID</th>
                    </tr>
                  </thead>
                  <tbody>
                    {liveRun.attempts.map((a) => (
                      <tr key={a.attempt}>
                        <td>#{a.attempt}</td>
                        <td>
                          <code>HTTP {a.httpStatus}</code>
                        </td>
                        <td>{a.replayed ? 'Idempotent Replay (200)' : 'New Order Accepted (202)'}</td>
                        <td>
                          <code>{a.orderId}</code>
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
              <p className={styles.muted}>
                Key: <code>{liveRun.idempotencyKey}</code> · Verified at {liveRun.executedAt}
              </p>
            </div>
          )}
        </div>
      }
      resultsSlot={
        <div>
          <div style={{ marginBottom: '0.4rem' }}>
            <EvidenceBadge mode="RECORDED" />{' '}
            <span className={styles.muted}>Verified concurrency runs (2026-12-14):</span>
          </div>
          <ul style={{ margin: 0, paddingLeft: '1.25rem', fontSize: '0.9rem' }}>
            <li>
              <strong>10x concurrent identical POSTs (DEMO-DUP-MXN1Q9XE):</strong>{' '}
              <code>1 × HTTP 202</code> + <code>9 × HTTP 200</code> replay, strictly{' '}
              <strong>1 order created</strong>, <code>1</code> inventory unit deducted (10 &rarr; 9).
            </li>
            <li>
              <strong>20-thread integration test (`OrderApiIntegrationTest`):</strong> 20 concurrent
              identical POSTs create strictly 1 order row in PostgreSQL.
            </li>
            <li>
              <strong>Playwright E2E (#3 &amp; #4):</strong> Reload + double-click + timeout retry
              all verified <code>GET /api/orders totalElements === 1</code>.
            </li>
          </ul>
        </div>
      }
      codeTitle="User-Scoped Transactional Idempotency & Replay Before External Validation"
      codePath="order-service/src/main/java/com/flashcart/order/service/OrderService.java"
      codeSnippet={`// 1. Check existing idempotency record BEFORE calling catalog-service
Optional<IdempotencyRecord> existing = idempotencyRepository.findByUserIdAndKey(userId, key);
if (existing.isPresent()) {
    if (!existing.get().requestHash().equals(payloadHash)) {
        throw new OrderException(HttpStatus.CONFLICT, "IDEMPOTENCY_CONFLICT", "Different payload");
    }
    return new CreateOrderOutcome(true, deserialize(existing.get().responseJson())); // HTTP 200
}
// 2. Otherwise validate prices, persist order + items + history + outbox + idempotency atomically -> HTTP 202`}
      testEvidence="OrderApiIntegrationTest (20 concurrent identical POSTs + 409 payload conflict), frontend/src/__tests__/checkoutStorage.test.ts, frontend/e2e/checkout-tracking.spec.ts (#3, #4)."
      tradeoffs="Replaying before calling Catalog avoids redundant downstream calls on retry, and storing the canonical payload hash prevents a buggy client from reusing an old key for a different cart."
    />
  );
}
