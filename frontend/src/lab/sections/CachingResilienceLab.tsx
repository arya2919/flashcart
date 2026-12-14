import { useState } from 'react';
import { getProduct, searchProducts } from '../../api/catalog';
import { ErrorBanner } from '../../components/ErrorBanner';
import { EvidenceBadge } from '../components/EvidenceBadge';
import { LabSectionCard } from '../components/LabSectionCard';
import styles from './LabWidgets.module.css';

interface CacheTimingSample {
  sku: string;
  firstReadMs: number;
  secondReadMs: number;
  thirdReadMs: number;
  executedAt: string;
}

export function CachingResilienceLab() {
  const [running, setRunning] = useState(false);
  const [error, setError] = useState<unknown>(null);
  const [sample, setSample] = useState<CacheTimingSample | null>(null);

  const runLiveReadTiming = async () => {
    setRunning(true);
    setError(null);
    try {
      const search = await searchProducts({ q: 'Headphones', size: 1 });
      const prod = search.items[0];
      if (!prod) throw new Error('No product available to probe.');

      const measure = async () => {
        const t0 = performance.now();
        await getProduct(prod.id);
        return Math.round(performance.now() - t0);
      };

      const firstReadMs = await measure();
      const secondReadMs = await measure();
      const thirdReadMs = await measure();

      setSample({
        sku: prod.sku,
        firstReadMs,
        secondReadMs,
        thirdReadMs,
        executedAt: new Date().toISOString(),
      });
    } catch (err) {
      setError(err);
    } finally {
      setRunning(false);
    }
  };

  return (
    <LabSectionCard
      number={6}
      title="Redis Caching & Resilience"
      subtitle="Single-flight catalog snapshot caching, 10s negative 404 caching, Resilience4j circuit breakers, bulkheads, and stale:true fallback."
      modes={['LIVE', 'RECORDED']}
      problem="Every cart read needs product names and prices from catalog-service. Under hot-SKU spikes, cache stampedes overwhelm PostgreSQL, and a catalog outage would break cart viewing unless bounded fallback exists."
      solution="cart-service caches product snapshots in Redis with 60s TTL + 6s jitter, single-flight CompletableFuture coalescing (N concurrent misses = 1 catalog call), 10s negative caching for authoritative 404s only (never 5xx), Resilience4j circuit breaker (50% / 20 calls / 10s open) + bulkhead (25 concurrent), and 15m last-known-good (LKG) snapshots flagged stale:true for reads only—never bypassing authoritative checkout price validation."
      demoSlot={
        <div>
          <div className={styles.actionRow}>
            <button
              type="button"
              className={styles.runBtn}
              disabled={running}
              onClick={() => void runLiveReadTiming()}
            >
              {running ? 'Measuring live reads...' : 'Measure LIVE Gateway Read Latency (3x)'}
            </button>
            <EvidenceBadge mode="LIVE" />
          </div>

          {error !== null && <ErrorBanner error={error} title="Read timing probe failed" />}

          {sample && (
            <div className={styles.kpiGrid}>
              <div className={styles.kpi}>
                <div className={styles.kpiLabel}>SKU Probed</div>
                <div className={styles.kpiVal}>{sample.sku}</div>
              </div>
              <div className={styles.kpi}>
                <div className={styles.kpiLabel}>Read #1</div>
                <div className={styles.kpiVal}>{sample.firstReadMs} ms</div>
              </div>
              <div className={styles.kpi}>
                <div className={styles.kpiLabel}>Read #2</div>
                <div className={styles.kpiVal}>{sample.secondReadMs} ms</div>
              </div>
              <div className={styles.kpi}>
                <div className={styles.kpiLabel}>Read #3</div>
                <div className={styles.kpiVal}>{sample.thirdReadMs} ms</div>
              </div>
            </div>
          )}
        </div>
      }
      resultsSlot={
        <div>
          <div style={{ marginBottom: '0.4rem' }}>
            <EvidenceBadge mode="RECORDED" />{' '}
            <span className={styles.muted}>Measured Phase 11.5 &amp; Phase 9.3 evidence:</span>
          </div>
          <div className={styles.kpiGrid}>
            <div className={styles.kpi}>
              <div className={styles.kpiLabel}>Cache Hit Ratio (5m)</div>
              <div className={styles.kpiVal}>99.87%</div>
            </div>
            <div className={styles.kpi}>
              <div className={styles.kpiLabel}>Cumulative Hit Ratio</div>
              <div className={styles.kpiVal}>99.98%</div>
            </div>
            <div className={styles.kpi}>
              <div className={styles.kpiLabel}>Negative 404 TTL</div>
              <div className={styles.kpiVal}>10s (404 only)</div>
            </div>
            <div className={styles.kpi}>
              <div className={styles.kpiLabel}>Catalog Bulkhead Cap</div>
              <div className={styles.kpiVal}>25 concurrent</div>
            </div>
          </div>
          <p className={styles.muted}>
            Note: During Phase 11.5 Hot Item (`hot02`), the 25-call bulkhead intentionally shed 8
            excess calls (`0.29%` `503`) to protect catalog-service from thread exhaustion.
          </p>
        </div>
      }
      codeTitle="Single-Flight Coalescing & Mutually Exclusive Cache Metrics"
      codePath="cart-service/src/main/java/com/flashcart/cart/cache/CatalogProductCache.java"
      codeSnippet={`// Concurrent misses for the same productId share one in-flight CompletableFuture.
// Only the leader records 'miss'/'not_found'/'error' (1 origin outcome per HTTP call).
// Authoritative 404s cache a 10s sentinel; infrastructure 5xx/timeouts are NEVER cached.
CompletableFuture<CacheLookupResult> flight = inFlight.computeIfAbsent(productId, id -> ...);`}
      testEvidence="CatalogProductCacheIntegrationTest (cold miss, hit, 10s negative expiry, N concurrent misses -> 1 WireMock call), CartResilienceIntegrationTest (breaker open -> stale:true LKG fallback -> recovery), docs/resilience.md."
      tradeoffs="Serving stale:true LKG prices keeps cart reads available during a catalog outage without risking financial drift, because POST /api/orders always validates prices authoritatively against catalog-service and rejects drift with HTTP 409."
    />
  );
}
