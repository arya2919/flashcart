import { describe, expect, it } from 'vitest';
import { parseAuditOutput } from '../server/audit.js';
import { loadConfig } from '../server/config.js';
import { DemoBusyError, DemoMutex } from '../server/demos.js';
import { parsePrometheusTextMetric } from '../server/metrics.js';

describe('Engineering Demo Console safeguards and parsers', () => {
  it('defaults to disabled and binds strictly to loopback 127.0.0.1', () => {
    const cfg = loadConfig({});
    expect(cfg.enabled).toBe(false);
    expect(cfg.host).toBe('127.0.0.1');
    expect(cfg.port).toBe(3099);
  });

  it('enforces exclusive demo execution via DemoMutex', async () => {
    const mutex = new DemoMutex();
    let release!: () => void;
    const first = mutex.runExclusive(
      () =>
        new Promise<string>((resolve) => {
          release = () => resolve('done');
        }),
    );

    await expect(mutex.runExclusive(async () => 'second')).rejects.toBeInstanceOf(DemoBusyError);
    release();
    expect(await first).toBe('done');
    expect(await mutex.runExclusive(async () => 'after-release')).toBe('after-release');
  });

  it('parses real Prometheus text format metrics accurately', () => {
    const sample = [
      '# TYPE payment_charges_total counter',
      'payment_charges_total{application="payment-service",result="captured"} 14.0',
      'payment_charges_total{application="payment-service",result="declined"} 2.0',
      'cart_catalog_cache_hit_ratio{application="cart-service"} 0.9985',
    ].join('\n');

    const charges = parsePrometheusTextMetric(sample, 'payment_charges_total');
    expect(charges).toHaveLength(2);
    expect(charges[0]).toEqual({
      labels: { application: 'payment-service', result: 'captured' },
      value: 14,
    });
    expect(parsePrometheusTextMetric(sample, 'cart_catalog_cache_hit_ratio')[0]?.value).toBe(0.9985);
  });

  it('parses consistency audit PASS/FAIL rules accurately', () => {
    const output = [
      'PASS | RULE 1: Stock bounds (0 <= reserved <= on_hand) | discrepancies=0',
      'FAIL | RULE 4: CONFIRMED orders match CONFIRMED stock & CAPTURED payment | discrepancies=2',
    ].join('\n');

    expect(parseAuditOutput(output)).toEqual([
      { status: 'PASS', rule: 'RULE 1: Stock bounds (0 <= reserved <= on_hand)', discrepancies: 0 },
      {
        status: 'FAIL',
        rule: 'RULE 4: CONFIRMED orders match CONFIRMED stock & CAPTURED payment',
        discrepancies: 2,
      },
    ]);
  });
});
