import { useState } from 'react';
import { EvidenceBadge } from '../components/EvidenceBadge';
import { LabSectionCard } from '../components/LabSectionCard';
import { VERIFICATION_MATRIX } from '../data/verifiedEvidence';
import type { EvidenceMode } from '../types';
import styles from './VerificationEvidenceLab.module.css';

const FILTER_OPTIONS: Array<'ALL' | EvidenceMode> = [
  'ALL',
  'RECORDED',
  'SIMULATED',
  'NOT VERIFIED',
];

export function VerificationEvidenceLab() {
  const [modeFilter, setModeFilter] = useState<'ALL' | EvidenceMode>('ALL');

  const rows =
    modeFilter === 'ALL'
      ? VERIFICATION_MATRIX
      : VERIFICATION_MATRIX.filter((r) => r.mode === modeFilter);

  return (
    <LabSectionCard
      number={10}
      title="Verification Evidence Matrix"
      subtitle="Every engineering claim mapped to exact repository files, automated test suites, measured outcomes, execution dates, and reproducible commands."
      modes={['RECORDED', 'NOT VERIFIED']}
      problem="Portfolio projects often make broad architectural claims ('handles high concurrency', 'fault-tolerant') without reproducible proof, execution timestamps, or honest reporting of unverified areas."
      solution="Every FlashCart engineering claim is backed by real PostgreSQL/Kafka/Redis/Elasticsearch Testcontainers suites, k6 benchmark artifacts, Playwright E2E checks, and an 8-rule read-only SQL consistency audit—with pending items explicitly marked NOT VERIFIED."
      demoSlot={
        <div>
          <div className={styles.filters} role="group" aria-label="Filter evidence by mode">
            {FILTER_OPTIONS.map((opt) => (
              <button
                key={opt}
                type="button"
                className={`${styles.filterBtn} ${modeFilter === opt ? styles.filterActive : ''}`}
                aria-pressed={modeFilter === opt}
                onClick={() => setModeFilter(opt)}
              >
                {opt}
              </button>
            ))}
          </div>

          <div className={styles.tableWrap}>
            <table className={styles.table}>
              <thead>
                <tr>
                  <th>Pillar</th>
                  <th>Mode</th>
                  <th>Claim &amp; Measured Outcome</th>
                  <th>Source &amp; Tests</th>
                  <th>Date &amp; Command</th>
                </tr>
              </thead>
              <tbody>
                {rows.map((row) => (
                  <tr key={row.id}>
                    <td>
                      <strong>{row.pillar}</strong>
                    </td>
                    <td>
                      <EvidenceBadge mode={row.mode} />
                    </td>
                    <td>
                      <div>{row.claim}</div>
                      <div style={{ color: 'var(--fc-text-muted)', marginTop: '0.25rem' }}>
                        {row.measuredOutcome}
                      </div>
                    </td>
                    <td>
                      <div>
                        {row.sourceFiles.map((f) => (
                          <div key={f}>
                            <code>{f}</code>
                          </div>
                        ))}
                      </div>
                      <div style={{ color: 'var(--fc-text-muted)', marginTop: '0.25rem' }}>
                        Tests: {row.testEvidence}
                      </div>
                    </td>
                    <td>
                      <div>{row.executedAt}</div>
                      <code className={styles.cmd}>{row.command}</code>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      }
      resultsSlot={
        <p style={{ margin: 0, fontSize: '0.9rem' }}>
          <strong>{VERIFICATION_MATRIX.filter((r) => r.mode !== 'NOT VERIFIED').length}</strong>{' '}
          pillars backed by executed automated tests, benchmarks, and SQL audits;{' '}
          <strong>{VERIFICATION_MATRIX.filter((r) => r.mode === 'NOT VERIFIED').length}</strong>{' '}
          deferred item (Phase 14 multi-node chaos recovery) transparently labeled{' '}
          <code>NOT VERIFIED</code>.
        </p>
      }
      codeTitle="Read-Only Cross-Service Consistency Audit Entrypoint"
      codePath="tools/audit/run-consistency-audit.sh"
      codeSnippet={`# Connects read-only (default_transaction_read_only=on) to catalog_db,
# inventory_db, order_db, and payment_db to verify all 8 global invariants.
POSTGRES_PORT=15436 POSTGRES_HOST=127.0.0.1 \\
  tools/audit/run-consistency-audit.sh --all --sku-prefix K8S-`}
      testEvidence="tools/audit/test-consistency-audit.sh (Suite A healthy fixtures: 8/8 PASS exit 0; Suite B deliberately corrupted fixtures: 0/8 PASS, 8/8 violations detected exit 2)."
      tradeoffs="Maintaining executable verification scripts alongside markdown reports takes extra discipline, but turns every interview question from hand-waving into verifiable engineering evidence."
    />
  );
}
