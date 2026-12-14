import type { ConsoleConfig } from './config.js';

export interface LiveMetricsSnapshot {
  source: 'prometheus' | 'actuator_scrape' | 'unavailable';
  collectedAt: string;
  gatewayThroughputRps: number | null;
  gatewayP95Ms: number | null;
  cartCacheHitRatio: number | null;
  cartCacheRequestsTotal: number | null;
  outboxPendingTotal: number | null;
  kafkaMaxConsumerLag: number | null;
  paymentChargesTotal: Record<string, number>;
  paymentDuplicatesPrevented: number | null;
  note?: string;
}

export function parsePrometheusTextMetric(
  body: string,
  metricName: string,
): Array<{ labels: Record<string, string>; value: number }> {
  const results: Array<{ labels: Record<string, string>; value: number }> = [];
  const lines = body.split('\n');
  for (const line of lines) {
    const trimmed = line.trim();
    if (!trimmed || trimmed.startsWith('#')) continue;
    if (!trimmed.startsWith(metricName)) continue;
    const afterName = trimmed.slice(metricName.length);
    if (afterName[0] !== ' ' && afterName[0] !== '{') continue;

    let labels: Record<string, string> = {};
    let rest = afterName;
    if (afterName.startsWith('{')) {
      const closeIdx = afterName.indexOf('}');
      if (closeIdx === -1) continue;
      const labelStr = afterName.slice(1, closeIdx);
      for (const pair of labelStr.split(',')) {
        const eq = pair.indexOf('=');
        if (eq > 0) {
          const k = pair.slice(0, eq).trim();
          const v = pair.slice(eq + 1).trim().replace(/^"|"$/g, '');
          labels[k] = v;
        }
      }
      rest = afterName.slice(closeIdx + 1);
    }
    const val = Number.parseFloat(rest.trim().split(/\s+/)[0] ?? '');
    if (Number.isFinite(val)) {
      results.push({ labels, value: val });
    }
  }
  return results;
}

async function queryPromQL(
  promUrl: string,
  expr: string,
): Promise<Array<{ metric: Record<string, string>; value: [number, string] }> | null> {
  try {
    const url = `${promUrl}/api/v1/query?query=${encodeURIComponent(expr)}`;
    const res = await fetch(url, { signal: AbortSignal.timeout(2000) });
    if (!res.ok) return null;
    const json = (await res.json()) as {
      status?: string;
      data?: { result?: Array<{ metric: Record<string, string>; value: [number, string] }> };
    };
    return json.status === 'success' ? (json.data?.result ?? []) : null;
  } catch {
    return null;
  }
}

async function scrapeActuator(url: string): Promise<string | null> {
  try {
    const res = await fetch(url, { signal: AbortSignal.timeout(2500) });
    if (!res.ok) return null;
    return await res.text();
  } catch {
    return null;
  }
}

export async function collectLiveMetrics(config: ConsoleConfig): Promise<LiveMetricsSnapshot> {
  const collectedAt = new Date().toISOString();

  // 1. Prefer Prometheus PromQL if Prometheus is running
  const promCheck = await queryPromQL(config.prometheusUrl, 'up');
  if (promCheck !== null) {
    const [rps, p95, hitRatio, outbox, lag, charges, dups] = await Promise.all([
      queryPromQL(
        config.prometheusUrl,
        'sum(rate(http_server_requests_seconds_count{application="api-gateway"}[5m]))',
      ),
      queryPromQL(
        config.prometheusUrl,
        'histogram_quantile(0.95, sum by (le) (rate(http_server_requests_seconds_bucket{application="api-gateway"}[5m]))) * 1000',
      ),
      queryPromQL(
        config.prometheusUrl,
        'sum(rate(cart_catalog_cache_requests_total{outcome=~"hit|negative_hit"}[5m])) / sum(rate(cart_catalog_cache_requests_total{outcome=~"hit|negative_hit|miss|not_found"}[5m]))',
      ),
      queryPromQL(config.prometheusUrl, 'sum(outbox_pending_events)'),
      queryPromQL(config.prometheusUrl, 'max(kafka_consumer_fetch_manager_records_lag_max)'),
      queryPromQL(config.prometheusUrl, 'sum by (result) (payment_charges_total)'),
      queryPromQL(config.prometheusUrl, 'sum(payment_duplicate_prevented_total)'),
    ]);

    const firstNum = (
      arr: Array<{ metric: Record<string, string>; value: [number, string] }> | null,
    ) => {
      const v = arr?.[0]?.value?.[1];
      if (v === undefined) return null;
      const n = Number.parseFloat(v);
      return Number.isFinite(n) ? n : null;
    };

    const paymentChargesTotal: Record<string, number> = {};
    for (const row of charges ?? []) {
      const k = row.metric.result || 'unknown';
      const n = Number.parseFloat(row.value[1]);
      if (Number.isFinite(n)) paymentChargesTotal[k] = n;
    }

    return {
      source: 'prometheus',
      collectedAt,
      gatewayThroughputRps: firstNum(rps),
      gatewayP95Ms: firstNum(p95),
      cartCacheHitRatio: firstNum(hitRatio),
      cartCacheRequestsTotal: null,
      outboxPendingTotal: firstNum(outbox),
      kafkaMaxConsumerLag: firstNum(lag),
      paymentChargesTotal,
      paymentDuplicatesPrevented: firstNum(dups),
    };
  }

  // 2. Fallback: scrape live /actuator/prometheus endpoints directly from running pods
  const [gwText, cartText, orderText, payText, invText] = await Promise.all([
    scrapeActuator(`${config.gatewayMgmtUrl}/actuator/prometheus`),
    scrapeActuator(`${config.cartUrl}/actuator/prometheus`),
    scrapeActuator(`${config.orderUrl}/actuator/prometheus`),
    scrapeActuator(`${config.paymentUrl}/actuator/prometheus`),
    scrapeActuator(`${config.inventoryUrl}/actuator/prometheus`),
  ]);

  if (!gwText && !cartText && !orderText && !payText) {
    return {
      source: 'unavailable',
      collectedAt,
      gatewayThroughputRps: null,
      gatewayP95Ms: null,
      cartCacheHitRatio: null,
      cartCacheRequestsTotal: null,
      outboxPendingTotal: null,
      kafkaMaxConsumerLag: null,
      paymentChargesTotal: {},
      paymentDuplicatesPrevented: null,
      note: 'Neither Prometheus (:9090) nor service /actuator/prometheus endpoints are reachable.',
    };
  }

  // Compute real cumulative values directly from scraped Micrometer text (never fabricated)
  const hitRatioSamples = cartText
    ? parsePrometheusTextMetric(cartText, 'cart_catalog_cache_hit_ratio')
    : [];
  const cartReqSamples = cartText
    ? parsePrometheusTextMetric(cartText, 'cart_catalog_cache_requests_total')
    : [];
  const cartCacheRequestsTotal = cartReqSamples.reduce((acc, s) => acc + s.value, 0);

  let outboxPendingTotal = 0;
  for (const txt of [orderText, payText, invText]) {
    if (!txt) continue;
    for (const s of parsePrometheusTextMetric(txt, 'outbox_pending_events')) {
      outboxPendingTotal += s.value;
    }
  }

  let kafkaMaxConsumerLag: number | null = null;
  for (const txt of [orderText, payText, invText]) {
    if (!txt) continue;
    for (const s of parsePrometheusTextMetric(txt, 'kafka_consumer_fetch_manager_records_lag_max')) {
      kafkaMaxConsumerLag =
        kafkaMaxConsumerLag === null ? s.value : Math.max(kafkaMaxConsumerLag, s.value);
    }
  }

  const paymentChargesTotal: Record<string, number> = {};
  if (payText) {
    for (const s of parsePrometheusTextMetric(payText, 'payment_charges_total')) {
      const k = s.labels.result || 'unknown';
      paymentChargesTotal[k] = (paymentChargesTotal[k] ?? 0) + s.value;
    }
  }
  const dupSamples = payText
    ? parsePrometheusTextMetric(payText, 'payment_duplicate_prevented_total')
    : [];
  const paymentDuplicatesPrevented = dupSamples.reduce((acc, s) => acc + s.value, 0);

  const gwCountSamples = gwText
    ? parsePrometheusTextMetric(gwText, 'http_server_requests_seconds_count')
    : [];
  const gwSumSamples = gwText
    ? parsePrometheusTextMetric(gwText, 'http_server_requests_seconds_sum')
    : [];
  const totalGwReqs = gwCountSamples.reduce((a, s) => a + s.value, 0);
  const totalGwSecs = gwSumSamples.reduce((a, s) => a + s.value, 0);

  return {
    source: 'actuator_scrape',
    collectedAt,
    gatewayThroughputRps: totalGwReqs > 0 ? Number(totalGwReqs.toFixed(0)) : null,
    gatewayP95Ms:
      totalGwReqs > 0 ? Number(((totalGwSecs / totalGwReqs) * 1000).toFixed(1)) : null,
    cartCacheHitRatio: hitRatioSamples[0]?.value ?? null,
    cartCacheRequestsTotal,
    outboxPendingTotal,
    kafkaMaxConsumerLag,
    paymentChargesTotal,
    paymentDuplicatesPrevented,
    note: 'Prometheus (:9090) not running — showing live /actuator/prometheus scrape values (gateway shows total requests & mean latency; start `make up-obs` for 5m rate & p95/p99 PromQL).',
  };
}
