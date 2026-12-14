import { EvidenceBadge } from '../components/EvidenceBadge';
import { LabSectionCard } from '../components/LabSectionCard';
import styles from './LabWidgets.module.css';

export function ConcurrencyLab() {
  return (
    <LabSectionCard
      number={2}
      title="Inventory Concurrency & Overselling Prevention"
      subtitle="Comparing Conditional UPDATE, Pessimistic Locking, and Optimistic Locking under hot-SKU contention on real PostgreSQL 16."
      modes={['RECORDED']}
      problem="When 200+ shoppers race to buy the last unit in stock, naive read-modify-write checks read available=1 concurrently and oversell inventory—violating 0 <= reserved <= on_hand."
      solution="inventory-service enforces database CHECK constraints (0 <= reserved AND reserved <= on_hand), deterministic SKU lock ordering across multi-item orders, and an atomic Conditional UPDATE that increments reserved only if (on_hand - reserved) >= quantity—rolling back the entire multi-item transaction if any SKU fails."
      demoSlot={
        <div>
          <div style={{ marginBottom: '0.45rem' }}>
            <EvidenceBadge mode="RECORDED" />{' '}
            <strong>PostgreSQL 16 Locking Benchmark (stock=50, 500 concurrent unique orders · 2026-12-11)</strong>
          </div>
          <div className={styles.tableWrap}>
            <table className={styles.table}>
              <thead>
                <tr>
                  <th>Strategy</th>
                  <th>Wall Time</th>
                  <th>Throughput</th>
                  <th>p95 / p99</th>
                  <th>Succeeded / Rejected</th>
                  <th>Retries</th>
                </tr>
              </thead>
              <tbody>
                <tr>
                  <td><strong>Conditional UPDATE (Production)</strong></td>
                  <td><strong>208.6 ms</strong></td>
                  <td><strong>2,397.1 ops/s</strong></td>
                  <td>184.5 / 187.0 ms</td>
                  <td>50 / 450</td>
                  <td><strong>0</strong></td>
                </tr>
                <tr>
                  <td>Pessimistic <code>SELECT ... FOR UPDATE</code></td>
                  <td>236.9 ms</td>
                  <td>2,111.0 ops/s</td>
                  <td>221.0 / 227.0 ms</td>
                  <td>50 / 450</td>
                  <td>0</td>
                </tr>
                <tr>
                  <td>Optimistic <code>@Version</code> (max 10 retries)</td>
                  <td>247.5 ms</td>
                  <td>2,020.3 ops/s</td>
                  <td>239.7 / 241.4 ms</td>
                  <td>50 / 450</td>
                  <td>373</td>
                </tr>
              </tbody>
            </table>
          </div>
        </div>
      }
      resultsSlot={
        <div>
          <div className={styles.kpiGrid}>
            <div className={styles.kpi}>
              <div className={styles.kpiLabel}>Last-Item (1 vs 200 × 20)</div>
              <div className={styles.kpiVal}>1 / 199 (0 oversold)</div>
            </div>
            <div className={styles.kpi}>
              <div className={styles.kpiLabel}>k6 Hot Item (100 vs 500)</div>
              <div className={styles.kpiVal}>100 / 400 (0 oversold)</div>
            </div>
            <div className={styles.kpi}>
              <div className={styles.kpiLabel}>Demo Console (1 vs 15)</div>
              <div className={styles.kpiVal}>1 / 14 (4.90s)</div>
            </div>
            <div className={styles.kpi}>
              <div className={styles.kpiLabel}>SQL Consistency Audit</div>
              <div className={`${styles.kpiVal} ${styles.statusPass}`}>8/8 PASS</div>
            </div>
          </div>
          <p className={styles.muted}>
            Live Demo Console run <code>DEMO-LAST-MXN1Q48W</code> (2026-12-14): Winner{' '}
            <code>a309d7d0-21d2-4315-8ccb-e268d0c92148</code>, final stock{' '}
            <code>onHand=0, reserved=0, available=0</code>.
          </p>
        </div>
      }
      codeTitle="Atomic Conditional UPDATE with Zero-Oversell Guard"
      codePath="inventory-service/src/main/java/com/flashcart/inventory/repository/StockItemRepository.java"
      codeSnippet={`@Modifying
@Query("""
    UPDATE StockItem s
       SET s.reserved = s.reserved + :quantity,
           s.version  = s.version + 1,
           s.updatedAt = :now
     WHERE s.sku = :sku
       AND (s.onHand - s.reserved) >= :quantity
""")
int tryReserve(@Param("sku") String sku, @Param("quantity") int quantity, @Param("now") Instant now);`}
      testEvidence="InventoryConcurrencyIntegrationTest (20x last-item, 500-way hot-SKU, retry dedupe), InventoryLockingBenchmarkTest, docs/benchmarks/inventory-locking.md, tools/audit/run-consistency-audit.sh."
      tradeoffs="Conditional UPDATE achieves the highest throughput (2,397 ops/s) and lowest tail latency without application retry storms (unlike Optimistic @Version's 373 retries) or extended row-lock hold times (unlike Pessimistic SELECT FOR UPDATE)."
    />
  );
}
