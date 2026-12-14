import type { ReactNode } from 'react';
import type { EvidenceMode } from '../types';
import { EvidenceBadge } from './EvidenceBadge';
import styles from './LabSectionCard.module.css';

interface LabSectionCardProps {
  number: number;
  title: string;
  subtitle: string;
  modes: EvidenceMode[];
  problem: string;
  solution: string;
  demoSlot: ReactNode;
  resultsSlot: ReactNode;
  codeTitle: string;
  codePath: string;
  codeSnippet: string;
  testEvidence: string;
  tradeoffs: string;
}

export function LabSectionCard({
  number,
  title,
  subtitle,
  modes,
  problem,
  solution,
  demoSlot,
  resultsSlot,
  codeTitle,
  codePath,
  codeSnippet,
  testEvidence,
  tradeoffs,
}: LabSectionCardProps) {
  return (
    <article className={styles.section} aria-labelledby={`lab-title-${number}`}>
      <header className={styles.header}>
        <div>
          <h1 id={`lab-title-${number}`} className={styles.title}>
            {number}. {title}
          </h1>
          <p className={styles.subtitle}>{subtitle}</p>
        </div>
        <div className={styles.badges}>
          {modes.map((m) => (
            <EvidenceBadge key={m} mode={m} />
          ))}
        </div>
      </header>

      <div className={styles.twoCol}>
        <section className={styles.card}>
          <h2 className={styles.cardTitle}>Engineering Problem</h2>
          <p className={styles.cardText}>{problem}</p>
        </section>
        <section className={styles.card}>
          <h2 className={styles.cardTitle}>Implemented Solution</h2>
          <p className={styles.cardText}>{solution}</p>
        </section>
      </div>

      <section className={styles.card}>
        <h2 className={styles.cardTitle}>Interactive Demonstration / Verified Execution</h2>
        {demoSlot}
      </section>

      <section className={styles.card}>
        <h2 className={styles.cardTitle}>Actual Results &amp; Business Invariants</h2>
        {resultsSlot}
      </section>

      <section className={styles.card}>
        <h2 className={styles.cardTitle}>{codeTitle}</h2>
        <div className={styles.meta}>
          Source: <code>{codePath}</code>
        </div>
        <pre className={styles.codeBlock}>
          <code>{codeSnippet}</code>
        </pre>
      </section>

      <div className={styles.twoCol}>
        <section className={styles.card}>
          <h2 className={styles.cardTitle}>Automated Test Evidence</h2>
          <p className={styles.cardText}>{testEvidence}</p>
        </section>
        <section className={styles.card}>
          <h2 className={styles.cardTitle}>Trade-offs &amp; Interview Explanation</h2>
          <p className={styles.cardText}>{tradeoffs}</p>
        </section>
      </div>
    </article>
  );
}
