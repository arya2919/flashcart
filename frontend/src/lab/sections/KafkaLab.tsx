import { EvidenceBadge } from '../components/EvidenceBadge';
import { LabSectionCard } from '../components/LabSectionCard';
import styles from './LabWidgets.module.css';

export function KafkaLab() {
  return (
    <LabSectionCard
      number={7}
      title="Kafka Reliability, Outbox & DLT Replay"
      subtitle="Eliminating dual-write bugs via outbox-starter, standardizing retry/DLT policies in messaging-starter, and safely replaying poison messages."
      modes={['RECORDED']}
      problem="Publishing to Kafka directly inside a service method causes dual-write anomalies (DB commits while Kafka fails, or Kafka publishes before DB rolls back), and unhandled poison messages can stall a partition indefinitely."
      solution="Shared outbox-starter relays DB-committed outbox_event rows using FOR UPDATE SKIP LOCKED (at-least-once delivery, preserving W3C traceparent). Shared messaging-starter enforces acks=all + producer idempotence, post-commit manual offset ack, 1s/2s/4s transient retries, immediate poison-message DLT routing (<5s), transactional inbox deduplication, and protected DLT replay with audit records."
      demoSlot={
        <div>
          <div style={{ marginBottom: '0.45rem' }}>
            <EvidenceBadge mode="RECORDED" />{' '}
            <strong>Verified Kafka Topic &amp; Reliability Topology (docs/kafka-design.md)</strong>
          </div>
          <div className={styles.tableWrap}>
            <table className={styles.table}>
              <thead>
                <tr>
                  <th>Topic</th>
                  <th>Partition Key</th>
                  <th>Producer / Consumer</th>
                  <th>Idempotency Mechanism</th>
                </tr>
              </thead>
              <tbody>
                <tr>
                  <td><code>catalog.product.v1</code></td>
                  <td><code>productId</code></td>
                  <td>catalog -&gt; search</td>
                  <td>Elasticsearch external versioning</td>
                </tr>
                <tr>
                  <td><code>inventory.commands.v1</code></td>
                  <td><code>orderId</code></td>
                  <td>order -&gt; inventory</td>
                  <td>Atomic <code>processed_message</code> inbox</td>
                </tr>
                <tr>
                  <td><code>payment.commands.v1</code></td>
                  <td><code>orderId</code></td>
                  <td>order -&gt; payment</td>
                  <td>Durable command state + stable gateway key</td>
                </tr>
                <tr>
                  <td><code>*.events.v1</code> &amp; <code>*.dlt</code></td>
                  <td><code>orderId</code></td>
                  <td>participants -&gt; order / DLT replay</td>
                  <td><code>saga_inbox</code> unique <code>message_id</code></td>
                </tr>
              </tbody>
            </table>
          </div>
        </div>
      }
      resultsSlot={
        <ul style={{ margin: 0, paddingLeft: '1.25rem', fontSize: '0.9rem' }}>
          <li>
            <strong>Poison-message routing:</strong> Non-retryable deserialization/validation errors
            route to <code>*.dlt</code> in <strong>&lt;5s</strong>, committing consumer offset only
            after broker-confirmed DLT publication.
          </li>
          <li>
            <strong>Protected DLT Replay (`order-service`):</strong> Fail-closed admin auth,
            dry-run preview, bounded batch &amp; rate limits, original <code>messageId</code>{' '}
            preservation, and durable replay audit table—repeated replays produce{' '}
            <strong>0 duplicate business effects</strong>.
          </li>
          <li>
            <strong>Outbox Lag:</strong> <code>outbox_pending_events = 0</code> verified across all
            services during steady-state and post-drain checks.
          </li>
        </ul>
      }
      codeTitle="Multi-Replica Safe Outbox Batch Claim (FOR UPDATE SKIP LOCKED)"
      codePath="outbox-starter/src/main/java/com/flashcart/outbox/JdbcOutboxStore.java"
      codeSnippet={`SELECT id, aggregate_type, aggregate_id, event_type, payload, traceparent, tracestate
  FROM outbox_event
 WHERE published_at IS NULL
 ORDER BY created_at ASC
 LIMIT :batchSize
   FOR UPDATE SKIP LOCKED`}
      testEvidence="OutboxStarterIntegrationTest, MessagingStarterIntegrationTest, DltReplayIntegrationTest, OutboxTracePropagationTest, docs/kafka-design.md."
      tradeoffs="Keying by orderId/productId guarantees per-aggregate ordering without global serialization, while at-least-once outbox delivery shifts deduplication responsibility to transactional inboxes and external versioning."
    />
  );
}
