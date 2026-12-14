import { Link } from 'react-router-dom';
import { ArchitectureDiagram } from '../components/ArchitectureDiagram';
import { EvidenceBadge } from '../components/EvidenceBadge';
import { LAB_NAV_ITEMS, VERIFICATION_MATRIX } from '../data/verifiedEvidence';
import styles from './LabOverview.module.css';

const LAB_DESCRIPTIONS: Record<string, string> = {
  concurrency: 'Conditional UPDATE vs Pessimistic & Optimistic locking under 500-way contention.',
  idempotency: 'Run LIVE 3x identical POST /api/orders and verify single backend order creation.',
  saga: 'Run LIVE SSE Saga checkout + inspect recorded payment decline compensation.',
  payment: 'Gateway 2s timeout -> UNKNOWN state -> scheduled reconciliation without double-charge.',
  caching: 'Live gateway read timing + 99.87% Redis hit ratio, single-flight & stale:true LKG.',
  kafka: 'Transactional outbox (SKIP LOCKED), inbox deduplication, <5s DLT & audited replay.',
  performance: 'Actual k6 throughput, p50/p95/p99 latency, search bottleneck & Phase 14 status.',
  kubernetes: '4 self-healing drills on kind, HPA scaling, Grafana dashboards & 21-span trace.',
  architecture: 'Interactive topology of all 7 microservices, 4 isolated DBs, Kafka & Traefik.',
  evidence: 'Filterable verification matrix linking every claim to code, tests & commands.',
};

export function LabOverview() {
  return (
    <div>
      <section className={styles.hero}>
        <span className={styles.eyebrow}>FlashCart Distributed Systems Portfolio</span>
        <h1 className={styles.title}>Engineering under the hood.</h1>
        <p className={styles.subtitle}>
          Interactive architecture, public-safe live experiments, and recorded verification evidence
          from real PostgreSQL, Redis, Kafka, Elasticsearch, k6, Playwright, and Kubernetes runs.
        </p>
      </section>

      <section className={styles.kpiRow} aria-label="Verified system measurements">
        <div className={styles.kpiCard}>
          <div className={styles.kpiLabel}>Conditional UPDATE</div>
          <div className={styles.kpiVal}>2,397 ops/s</div>
          <div className={styles.kpiSub}>RECORDED · 0 oversold (500-way)</div>
        </div>
        <div className={styles.kpiCard}>
          <div className={styles.kpiLabel}>Checkout Throughput</div>
          <div className={styles.kpiVal}>7.91 / sec</div>
          <div className={styles.kpiSub}>RECORDED · 2,640/2,640 Confirmed</div>
        </div>
        <div className={styles.kpiCard}>
          <div className={styles.kpiLabel}>Redis Cache Hit Ratio</div>
          <div className={styles.kpiVal}>99.87%</div>
          <div className={styles.kpiSub}>RECORDED · Single-flight + 10s 404</div>
        </div>
        <div className={styles.kpiCard}>
          <div className={styles.kpiLabel}>SQL Consistency Audit</div>
          <div className={styles.kpiVal}>8 / 8 PASS</div>
          <div className={styles.kpiSub}>RECORDED · 0 discrepancies</div>
        </div>
        <div className={styles.kpiCard}>
          <div className={styles.kpiLabel}>Kubernetes Drills</div>
          <div className={styles.kpiVal}>4 / 4 PASS</div>
          <div className={styles.kpiSub}>RECORDED · HPA 1 -&gt; 3 -&gt; 1</div>
        </div>
      </section>

      <section className={styles.block} aria-labelledby="overview-arch">
        <h2 id="overview-arch" className={styles.blockTitle}>
          Interactive Microservices Architecture
        </h2>
        <ArchitectureDiagram />
      </section>

      <section className={styles.block} aria-labelledby="overview-labs">
        <h2 id="overview-labs" className={styles.blockTitle}>
          Engineering Experiments &amp; Deep Dives
        </h2>
        <div className={styles.expGrid}>
          {LAB_NAV_ITEMS.map((item) => (
            <Link key={item.id} to={`/lab/${item.id}`} className={styles.expCard}>
              <div>
                <div className={styles.expHeader}>
                  <span className={styles.expNum}>LAB {String(item.number).padStart(2, '0')}</span>
                  <span style={{ display: 'inline-flex', gap: '0.3rem', flexWrap: 'wrap' }}>
                    {item.modes.map((m) => (
                      <EvidenceBadge key={m} mode={m} />
                    ))}
                  </span>
                </div>
                <h3 className={styles.expTitle}>{item.title}</h3>
                <p className={styles.expDesc}>{LAB_DESCRIPTIONS[item.id]}</p>
              </div>
              <span className={styles.expLink}>Open lab &rarr;</span>
            </Link>
          ))}
        </div>
      </section>

      <section className={styles.block} aria-labelledby="overview-evidence">
        <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: '0.85rem', flexWrap: 'wrap', gap: '0.5rem' }}>
          <h2 id="overview-evidence" className={styles.blockTitle} style={{ margin: 0 }}>
            Recent Verification Evidence
          </h2>
          <Link to="/lab/evidence" style={{ color: '#818cf8', fontWeight: 600, textDecoration: 'none', fontSize: '0.88rem' }}>
            View full matrix &rarr;
          </Link>
        </div>
        <div className={styles.evidenceList}>
          {VERIFICATION_MATRIX.slice(0, 4).map((row) => (
            <div key={row.id} className={styles.evidenceCard}>
              <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: '0.5rem' }}>
                <strong style={{ fontSize: '0.9rem' }}>{row.pillar}</strong>
                <EvidenceBadge mode={row.mode} />
              </div>
              <p style={{ margin: 0, fontSize: '0.83rem', color: '#cbd5e1' }}>{row.measuredOutcome}</p>
              <span style={{ fontSize: '0.75rem', color: '#94a3b8' }}>
                Executed {row.executedAt} · <code>{row.sourceFiles[0]}</code>
              </span>
            </div>
          ))}
        </div>
      </section>
    </div>
  );
}
