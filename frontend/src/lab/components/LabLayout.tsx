import { Link, Navigate, Route, Routes, useLocation } from 'react-router-dom';
import { LAB_NAV_ITEMS } from '../data/verifiedEvidence';
import { ArchitectureLab } from '../sections/ArchitectureLab';
import { CachingResilienceLab } from '../sections/CachingResilienceLab';
import { ConcurrencyLab } from '../sections/ConcurrencyLab';
import { IdempotencyLab } from '../sections/IdempotencyLab';
import { KafkaLab } from '../sections/KafkaLab';
import { KubernetesLab } from '../sections/KubernetesLab';
import { LabOverview } from '../sections/LabOverview';
import { PaymentLab } from '../sections/PaymentLab';
import { PerformanceLab } from '../sections/PerformanceLab';
import { SagaLab } from '../sections/SagaLab';
import { VerificationEvidenceLab } from '../sections/VerificationEvidenceLab';
import { EvidenceBadge } from './EvidenceBadge';
import styles from './LabLayout.module.css';

export default function LabLayout() {
  const location = useLocation();
  const isOverview = location.pathname === '/lab' || location.pathname === '/lab/';

  return (
    <div className={styles.labRoot}>
      <div className={styles.labInner}>
        <div className={styles.notice} role="note">
          <span>
            <strong>FlashCart Engineering Lab:</strong> Public-safe technical dashboard. Zero admin
            tokens or destructive controls are exposed; <code>X-User-Id</code> is a local-dev demo
            identity (fail-closed in AWS EKS).
          </span>
          <span style={{ display: 'inline-flex', gap: '0.35rem', flexWrap: 'wrap' }}>
            <EvidenceBadge mode="LIVE" />
            <EvidenceBadge mode="RECORDED" />
            <EvidenceBadge mode="SIMULATED" />
            <EvidenceBadge mode="NOT VERIFIED" />
          </span>
        </div>

        <div className={styles.shell}>
          <nav className={styles.sidebar} aria-label="Engineering Lab sections">
            <Link
              to="/lab"
              className={`${styles.navLink} ${isOverview ? styles.navLinkActive : ''}`}
              aria-current={isOverview ? 'page' : undefined}
            >
              <span>Overview</span>
            </Link>
            {LAB_NAV_ITEMS.map((item) => {
              const path = `/lab/${item.id}`;
              const active = location.pathname === path;
              return (
                <Link
                  key={item.id}
                  to={path}
                  className={`${styles.navLink} ${active ? styles.navLinkActive : ''}`}
                  aria-current={active ? 'page' : undefined}
                >
                  <span>
                    {item.number}. {item.shortTitle}
                  </span>
                  {item.modes.includes('LIVE') && <span className={styles.livePill}>LIVE</span>}
                </Link>
              );
            })}
          </nav>

          <div>
            <Routes>
              <Route index element={<LabOverview />} />
              <Route path="architecture" element={<ArchitectureLab />} />
              <Route path="concurrency" element={<ConcurrencyLab />} />
              <Route path="idempotency" element={<IdempotencyLab />} />
              <Route path="saga" element={<SagaLab />} />
              <Route path="payment" element={<PaymentLab />} />
              <Route path="caching" element={<CachingResilienceLab />} />
              <Route path="kafka" element={<KafkaLab />} />
              <Route path="performance" element={<PerformanceLab />} />
              <Route path="kubernetes" element={<KubernetesLab />} />
              <Route path="evidence" element={<VerificationEvidenceLab />} />
              <Route path="*" element={<Navigate to="/lab" replace />} />
            </Routes>
          </div>
        </div>
      </div>
    </div>
  );
}
