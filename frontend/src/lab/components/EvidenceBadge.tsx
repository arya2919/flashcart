import type { EvidenceMode } from '../types';
import styles from './EvidenceBadge.module.css';

interface EvidenceBadgeProps {
  mode: EvidenceMode;
}

const CLASS_BY_MODE: Record<EvidenceMode, string> = {
  LIVE: styles.live ?? '',
  RECORDED: styles.recorded ?? '',
  SIMULATED: styles.simulated ?? '',
  'NOT VERIFIED': styles.notVerified ?? '',
};

const TITLE_BY_MODE: Record<EvidenceMode, string> = {
  LIVE: 'Executed live against the running FlashCart gateway in this session',
  RECORDED: 'Measured from an actual executed test, benchmark, drill, or SQL audit',
  SIMULATED: 'Uses the isolated sim-gateway development payment profile (no real money)',
  'NOT VERIFIED': 'Planned or pending measurement — explicitly not fabricated',
};

export function EvidenceBadge({ mode }: EvidenceBadgeProps) {
  return (
    <span className={`${styles.badge} ${CLASS_BY_MODE[mode]}`} title={TITLE_BY_MODE[mode]}>
      {mode}
    </span>
  );
}
