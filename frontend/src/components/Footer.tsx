import { Link } from 'react-router-dom';
import styles from './Footer.module.css';

interface FooterProps {
  dark?: boolean;
}

export function Footer({ dark = false }: FooterProps) {
  return (
    <footer className={`${styles.footer} ${dark ? styles.footerDark : ''}`}>
      <div className={styles.inner}>
        <div className={styles.brandCol}>
          <span className={styles.brand}>FlashCart</span>
          <span className={styles.tagline}>
            Java 21 · Spring Boot 3.5 · Kafka · Redis · Elasticsearch · PostgreSQL · Kubernetes
          </span>
        </div>
        <nav className={styles.links} aria-label="Footer navigation">
          <Link to="/">Store</Link>
          <Link to="/lab">Engineering Lab</Link>
          <Link to="/lab/architecture">Architecture</Link>
          <Link to="/lab/performance">Benchmarks</Link>
          <Link to="/lab/evidence">Verification Evidence</Link>
          <Link to="/orders">Orders</Link>
        </nav>
      </div>
    </footer>
  );
}
