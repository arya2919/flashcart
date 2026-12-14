import { EvidenceBadge } from '../components/EvidenceBadge';
import { LabSectionCard } from '../components/LabSectionCard';
import styles from './LabWidgets.module.css';

export function PaymentLab() {
  return (
    <LabSectionCard
      number={5}
      title="Payment Reliability & UNKNOWN Reconciliation"
      subtitle="Handling ambiguous gateway timeouts without double-charging customers or holding database transactions open during HTTP calls."
      modes={['RECORDED', 'SIMULATED']}
      problem="If an external payment gateway charges a card and then times out before returning the HTTP response, treating the timeout as DECLINED cancels a paid order, while blindly retrying with a new key double-charges the customer."
      solution="payment-service claims one durable payment row per order (UNIQUE order_id) with a stable gateway_idempotency_key BEFORE calling the gateway outside any DB transaction (2s timeout). Ambiguous timeouts transition the payment to UNKNOWN (never DECLINED). A multi-instance-safe reconciliation sweeper queries gateway status and transitions UNKNOWN -> CAPTURED (or DECLINED) atomically with an outbox event."
      demoSlot={
        <div>
          <div style={{ marginBottom: '0.45rem' }}>
            <EvidenceBadge mode="RECORDED" /> <EvidenceBadge mode="SIMULATED" />{' '}
            <strong>Charge-Before-Timeout Recovery Execution (DEMO-TMO-MXN1QGWP · 2026-12-14)</strong>
          </div>
          <ul className={styles.timelineList}>
            <li className={styles.timelineRow}>
              <span><strong>1. INITIATED</strong> · Payment row &amp; stable <code>gateway_idempotency_key</code> committed before HTTP</span>
              <span className={styles.muted}>No DB lock held during HTTP</span>
            </li>
            <li className={styles.timelineRow}>
              <span><strong>2. Gateway Timeout (2s)</strong> · <code>sim-gateway</code> committed charge then delayed response 3.5s</span>
              <span className={styles.muted}>Payment marked <code>UNKNOWN</code></span>
            </li>
            <li className={styles.timelineRow}>
              <span><strong>3. Scheduled Reconciliation</strong> · Sweeper queries <code>GET /sim-gateway/payments/:key</code></span>
              <span className={styles.muted}>Discovers committed capture</span>
            </li>
            <li className={styles.timelineRow}>
              <span><strong>4. CAPTURED -&gt; CONFIRMED</strong> · Emits <code>PaymentCharged</code> outbox event, Saga confirms order</span>
              <span className={styles.statusPass}>Order ea9adacd... Confirmed · 45.88s · onHand=9</span>
            </li>
          </ul>
        </div>
      }
      resultsSlot={
        <div className={styles.kpiGrid}>
          <div className={styles.kpi}>
            <div className={styles.kpiLabel}>50 Concurrent Charges</div>
            <div className={styles.kpiVal}>1 Financial Op</div>
          </div>
          <div className={styles.kpi}>
            <div className={styles.kpiLabel}>Gateway HTTP Timeout</div>
            <div className={styles.kpiVal}>2,000 ms</div>
          </div>
          <div className={styles.kpi}>
            <div className={styles.kpiLabel}>Timeout Outcome</div>
            <div className={styles.kpiVal}>UNKNOWN -&gt; CAPTURED</div>
          </div>
          <div className={styles.kpi}>
            <div className={styles.kpiLabel}>Duplicate Charges</div>
            <div className={`${styles.kpiVal} ${styles.statusPass}`}>0 (Audit Rule 6)</div>
          </div>
        </div>
      }
      codeTitle="Non-Transactional Gateway Call & Ambiguous Timeout Classification"
      codePath="payment-service/src/main/java/com/flashcart/payment/service/PaymentProcessingService.java"
      codeSnippet={`// Step 1 (Tx A): Persist INITIATED payment + stable gatewayIdempotencyKey
// Step 2 (NO DB Tx): Execute gateway HTTP call with 2s timeout
try {
    GatewayChargeResult result = gatewayClient.charge(payment.gatewayIdempotencyKey(), amount, currency);
    // Step 3 (Tx B): Transition to CAPTURED or DECLINED + write outbox event atomically
} catch (GatewayAmbiguousException ex) {
    // Never mark DECLINED on timeout/5xx — transition to UNKNOWN for scheduled reconciliation
    markUnknown(payment.id(), ex.getMessage());
}`}
      testEvidence="PaymentProcessingIntegrationTest (50 concurrent charges -> 1 financial charge, charge-before-timeout recovery, crash recovery, idempotent refunds), SimulatedGatewayIntegrationTest."
      tradeoffs="Separating DB claim (Tx A), external HTTP call (no Tx), and outcome persistence (Tx B) prevents HikariCP connection pool exhaustion during gateway slowdowns, at the cost of implementing a durable UNKNOWN state and background reconciliation sweeper."
    />
  );
}
