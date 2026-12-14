import { useEffect, useRef, useState } from 'react';
import { searchProducts } from '../../api/catalog';
import { apiClient, GatewayApiClient } from '../../api/client';
import { createOrder } from '../../api/orders';
import { startOrderEventStream, type OrderStreamEvent } from '../../api/orderStream';
import { isSignedSessionMode } from '../../api/session';
import { ErrorBanner } from '../../components/ErrorBanner';
import { EvidenceBadge } from '../components/EvidenceBadge';
import { LabSectionCard } from '../components/LabSectionCard';
import styles from './LabWidgets.module.css';

export function SagaLab() {
  const [running, setRunning] = useState(false);
  const [cooldownUntil, setCooldownUntil] = useState(0);
  const [error, setError] = useState<unknown>(null);
  const [orderId, setOrderId] = useState<string | null>(null);
  const [events, setEvents] = useState<OrderStreamEvent[]>([]);
  const streamRef = useRef<{ stop: () => void } | null>(null);

  useEffect(() => {
    return () => {
      streamRef.current?.stop();
    };
  }, []);

  const runLiveSaga = async () => {
    if (Date.now() < cooldownUntil) {
      return;
    }
    streamRef.current?.stop();
    setRunning(true);
    setError(null);
    setEvents([]);
    setOrderId(null);

    try {
      const search = await searchProducts({ q: 'Headphones', size: 5 });
      const product = search.items.find((p) => p.status === 'ACTIVE');
      if (!product) {
        throw new Error('No ACTIVE product available for live Saga checkout.');
      }

      const ts = Date.now();
      const signedMode = isSignedSessionMode();
      const userId = signedMode ? '' : `lab-saga-${ts}`;
      const client = signedMode ? apiClient : new GatewayApiClient({ getUserId: () => userId });
      const created = await createOrder(
        {
          expectedCurrency: product.currency,
          items: [
            {
              productId: product.id,
              quantity: 1,
              expectedUnitPriceCents: product.priceCents,
            },
          ],
        },
        `lab-saga-key-${ts}`,
        client,
      );

      setCooldownUntil(Date.now() + 5_000);
      setOrderId(created.order.id);
      streamRef.current = startOrderEventStream({
        orderId: created.order.id,
        userId,
        onEvent: (ev) => {
          setEvents((prev) => [...prev, ev]);
          if (ev.status === 'Confirmed' || ev.status === 'Cancelled') {
            setRunning(false);
          }
        },
        onFallbackToPolling: () => {
          setRunning(false);
        },
      });
    } catch (err) {
      setError(err);
      setRunning(false);
    }
  };

  return (
    <LabSectionCard
      number={4}
      title="Distributed Saga Orchestration"
      subtitle="Coordinating multi-service checkout across Order, Inventory, and Payment with durable state, Kafka events, and automatic compensation."
      modes={['LIVE', 'RECORDED', 'SIMULATED']}
      problem="Without distributed two-phase commit (2PC), a checkout spanning order_db, inventory_db, and payment_db can partially fail—leaving reserved stock leaked when a payment declines."
      solution="order-service acts as a durable Saga orchestrator (saga_state + saga_inbox + outbox_event). Each step emits a correlated Kafka command (ReserveInventory -> ChargePayment -> ConfirmInventory). On payment decline, the orchestrator enters COMPENSATING, emits ReleaseInventory, and finalizes CANCELLED only after confirmed compensation."
      demoSlot={
        <div>
          <div className={styles.actionRow}>
            <button
              type="button"
              className={styles.runBtn}
              disabled={running}
              aria-busy={running}
              onClick={() => void runLiveSaga()}
            >
              {running ? 'Streaming live Saga SSE...' : 'Run LIVE Happy-Path Saga (SSE)'}
            </button>
            <EvidenceBadge mode="LIVE" />
            <span className={styles.muted}>
              Creates 1 real order &amp; streams <code>GET /api/orders/:id/events</code>
            </span>
          </div>

          {error !== null && <ErrorBanner error={error} title="Live Saga run failed" />}

          {orderId && (
            <div style={{ marginBottom: '0.75rem' }}>
              <div className={styles.muted}>
                Live Order ID: <code>{orderId}</code>
              </div>
              <ul className={styles.timelineList} aria-live="polite">
                {events.map((ev) => (
                  <li key={ev.eventSeq} className={styles.timelineRow}>
                    <span>
                      <strong>#{ev.eventSeq} · {ev.status}</strong> — {ev.message}
                    </span>
                    <span className={styles.muted}>{ev.timestamp}</span>
                  </li>
                ))}
              </ul>
            </div>
          )}

          <div style={{ marginTop: '1rem', paddingTop: '0.75rem', borderTop: '1px solid var(--fc-border)' }}>
            <div style={{ marginBottom: '0.4rem' }}>
              <EvidenceBadge mode="RECORDED" /> <EvidenceBadge mode="SIMULATED" />{' '}
              <strong>Payment Decline Compensation Execution (DEMO-DEC-MXN1QE3J · 2026-12-14)</strong>
            </div>
            <ul className={styles.timelineList}>
              <li className={styles.timelineRow}>
                <span><strong>1. PENDING</strong> · order-service emits <code>ReserveInventory</code> (qty=2)</span>
                <span className={styles.muted}>stock: onHand=10, reserved=2</span>
              </li>
              <li className={styles.timelineRow}>
                <span><strong>2. INVENTORY_RESERVED -&gt; PAYMENT_PENDING</strong> · emits <code>ChargePayment</code></span>
                <span className={styles.muted}>sim-gateway=DECLINE</span>
              </li>
              <li className={styles.timelineRow}>
                <span><strong>3. COMPENSATING</strong> · receives <code>PaymentDeclined</code>, emits <code>ReleaseInventory</code></span>
                <span className={styles.muted}>inventory-service releases 2 units</span>
              </li>
              <li className={styles.timelineRow}>
                <span><strong>4. CANCELLED</strong> · receives <code>InventoryReleased</code>, finalizes terminal state</span>
                <span className={styles.statusPass}>stockRestored=true (onHand=10, reserved=0) · 3.26s</span>
              </li>
            </ul>
          </div>
        </div>
      }
      resultsSlot={
        <ul style={{ margin: 0, paddingLeft: '1.25rem', fontSize: '0.9rem' }}>
          <li>
            <strong>Decline compensation (`DEMO-DEC-MXN1QE3J`):</strong> Order{' '}
            <code>c58e6f86-be7c-49bb-9b74-bbcc1b223743</code> reached <code>Cancelled</code> in{' '}
            <code>3.26s</code> with <code>stockRestored=true</code> (`onHand=10, reserved=0`).
          </li>
          <li>
            <strong>Failure matrix verified (`docs/saga-failure-matrix.md`):</strong> Service
            crashes, duplicate/reordered replies, Kafka outages, and watchdog retries all pass
            real PostgreSQL + Kafka Testcontainers integration tests.
          </li>
        </ul>
      }
      codeTitle="Durable Saga State Machine & Watchdog Recovery"
      codePath="order-service/src/main/java/com/flashcart/order/saga/SagaOrchestrator.java"
      codeSnippet={`// Every reply is validated against expected step, operation key & processed_message inbox,
// then saga_state + order_status_history + next outbox command commit atomically.
if (reply instanceof PaymentDeclinedEvent) {
    saga.enterCompensating(reply.reason());
    outboxStore.enqueue("ReleaseInventory", saga.orderId(), correlationId, payload);
}`}
      testEvidence="SagaFailureRecoveryIntegrationTest, SagaOrchestratorIntegrationTest, docs/saga-failure-matrix.md, Playwright E2E #1 & #2."
      tradeoffs="Orchestration centralizes workflow visibility and compensation sequencing inside order-service (avoiding cyclic choreography), while accepting eventual consistency—users see Placed -> Processing -> Confirmed/Cancelled asynchronously."
    />
  );
}
