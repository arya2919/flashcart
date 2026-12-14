import { EvidenceBadge } from '../components/EvidenceBadge';
import { LabSectionCard } from '../components/LabSectionCard';
import styles from './LabWidgets.module.css';

export function PerformanceLab() {
  return (
    <LabSectionCard
      number={8}
      title="Performance Dashboard (Actual k6 Measurements)"
      subtitle="Reproducible Phase 11.5 benchmark results on Apple M4 / 7.75 GiB Docker VM—retaining missed thresholds and unverified items honestly."
      modes={['RECORDED', 'NOT VERIFIED']}
      problem="Performance claims without reproducible load scripts, full percentile breakdowns, and consistency audits hide tail-latency bottlenecks and data corruption under stress."
      solution="Four reproducible k6 scripts (tools/load/01..04) executed against isolated BENCH-* fixtures with separate warm-up, measurement, Saga drain, and 8-rule SQL consistency verification (docs/benchmarks/results.md)."
      demoSlot={
        <div>
          <div style={{ marginBottom: '0.45rem' }}>
            <EvidenceBadge mode="RECORDED" />{' '}
            <strong>Phase 11.5 k6 Benchmark Runs (2026-12-13 · All Runs Retained)</strong>
          </div>
          <div className={styles.tableWrap}>
            <table className={styles.table}>
              <thead>
                <tr>
                  <th>Scenario</th>
                  <th>Load Profile</th>
                  <th>Throughput</th>
                  <th>p50 / p95 / p99</th>
                  <th>Business Outcome</th>
                  <th>Status</th>
                </tr>
              </thead>
              <tbody>
                <tr>
                  <td><strong>1. Browse (`brw01/02`)</strong></td>
                  <td>200 VUs, 2m45s</td>
                  <td>88–95 req/s</td>
                  <td>
                    <code>product_detail</code>: 27/73/122ms<br />
                    <code>search</code>: <strong>2,487/3,486/5,001ms</strong>
                  </td>
                  <td>512m ES saturated (1.19% 5s timeouts in brw02)</td>
                  <td className={styles.statusFail}>FAIL (Bottleneck #1)</td>
                </tr>
                <tr>
                  <td><strong>2. Checkout (`chk01`)</strong></td>
                  <td>10-&gt;100 VUs, 5m30s</td>
                  <td><strong>7.91 confirmed/s</strong></td>
                  <td>
                    <code>order_create</code>: 10/18/37ms<br />
                    E2E: 6.04/10.06/10.07s
                  </td>
                  <td><strong>2,640 / 2,640 Confirmed</strong> (0% errors)</td>
                  <td className={styles.statusPass}>PASS (4/4)</td>
                </tr>
                <tr>
                  <td><strong>3. Hot Item (`hot01/02`)</strong></td>
                  <td>500 orders vs 100 units</td>
                  <td>72.8–74.5 req/s</td>
                  <td><code>order_create</code> p95: 74–177ms</td>
                  <td><strong>100 Confirmed / 0 oversold</strong> (8/8 audit PASS)</td>
                  <td className={styles.statusPass}>PASS (2/2)</td>
                </tr>
                <tr>
                  <td><strong>4. Spike (`spk01`)</strong></td>
                  <td>10-&gt;300 VUs in 10s</td>
                  <td><strong>1,542.45 req/s</strong></td>
                  <td>Overall: 3.2/84.1/166.6ms</td>
                  <td><strong>101,715 HTTP 429</strong> · <strong>0.00% 5xx</strong></td>
                  <td className={styles.statusPass}>PASS (1/1)</td>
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
              <div className={styles.kpiLabel}>Confirmed Throughput</div>
              <div className={styles.kpiVal}>7.91 orders/s</div>
            </div>
            <div className={styles.kpi}>
              <div className={styles.kpiLabel}>Cart Cache Hit Ratio</div>
              <div className={styles.kpiVal}>99.87%</div>
            </div>
            <div className={styles.kpi}>
              <div className={styles.kpiLabel}>Inventory Discrepancies</div>
              <div className={`${styles.kpiVal} ${styles.statusPass}`}>0 (8/8 PASS)</div>
            </div>
            <div className={styles.kpi}>
              <div className={styles.kpiLabel}>Phase 14 Recovery</div>
              <div className={styles.kpiVal}>
                <EvidenceBadge mode="NOT VERIFIED" />
              </div>
            </div>
          </div>
          <p className={styles.muted}>
            <strong>Measured #1 Bottleneck:</strong> Single-node Elasticsearch (`512m` heap) running
            fuzzy `multi_match` + highlighting under 200 VUs. Proposed optimization (documented, not
            yet implemented): Redis short-TTL search result cache + exact-match-first query with
            zero-hit fuzzy fallback.
          </p>
        </div>
      }
      codeTitle="Reproducible k6 Checkout Benchmark Command"
      codePath="tools/load/02-checkout.js"
      codeSnippet={`# Run isolated checkout benchmark (10 -> 100 VUs over 5m) + post-drain SQL audit:
k6 run tools/load/02-checkout.js
tools/audit/run-consistency-audit.sh --user-prefix bench- --sku-prefix BENCH-`}
      testEvidence="12 raw JSON & Markdown k6 artifacts preserved in tools/load/results/ + docs/benchmarks/results.md."
      tradeoffs="Synchronous POST /orders stayed at p95=18ms while E2E confirmation p95 reached 10.06s at 100 VUs because outbox relays poll 50-row batches every 1s—tuning poll interval or adding Debezium CDC trades DB load for lower E2E latency."
    />
  );
}
