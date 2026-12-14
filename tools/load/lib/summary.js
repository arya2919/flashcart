import { GATEWAY_URL, RUN_ID, SCALE } from './common.js';

function val(metric, key) {
  if (!metric || !metric.values || metric.values[key] === undefined) {
    return 'n/a';
  }
  const v = metric.values[key];
  return typeof v === 'number' ? v.toFixed(2) : String(v);
}

function countVal(metric) {
  if (!metric || !metric.values || metric.values.count === undefined) {
    return 0;
  }
  return metric.values.count;
}

export function buildSummary(scenarioName, data) {
  const ts = new Date().toISOString().replace(/[:.]/g, '-');
  const resultsDir = __ENV.RESULTS_DIR || 'tools/load/results';
  const basePath = `${resultsDir}/${scenarioName}-${SCALE}-${RUN_ID}-${ts}`;

  const m = data.metrics || {};
  const httpDur = m['http_req_duration'];
  const e2eDur = m['order_e2e_duration'];
  const httpReqs = m['http_reqs'];
  const dropped = countVal(m['dropped_iterations']);
  const errRate = m['unexpected_errors'] && m['unexpected_errors'].values
    ? (m['unexpected_errors'].values.rate * 100).toFixed(2) + '%'
    : '0.00%';

  const lines = [
    `# k6 Load Test Summary — ${scenarioName}`,
    '',
    `- **Scale:** \`${SCALE}\``,
    `- **Run ID:** \`${RUN_ID}\``,
    `- **Gateway URL:** \`${GATEWAY_URL}\``,
    `- **Timestamp (UTC):** ${new Date().toISOString()}`,
    '',
    '## Core Metrics',
    '',
    '| Metric | Value |',
    '| :--- | :--- |',
    `| Total HTTP Requests | ${countVal(httpReqs)} (${val(httpReqs, 'rate')} req/s) |`,
    `| HTTP Latency p50 / p95 / p99 | ${val(httpDur, 'med')} ms / ${val(httpDur, 'p(95)')} ms / ${val(httpDur, 'p(99)')} ms |`,
    `| E2E Checkout Latency p50 / p95 / p99 | ${val(e2eDur, 'med')} ms / ${val(e2eDur, 'p(95)')} ms / ${val(e2eDur, 'p(99)')} ms |`,
    `| Orders Accepted (HTTP 202) | ${countVal(m['orders_accepted_202'])} |`,
    `| Orders Confirmed (Terminal) | ${countVal(m['orders_confirmed'])} |`,
    `| Orders Cancelled (Terminal) | ${countVal(m['orders_cancelled'])} |`,
    `| Orders Timed Out (Polling) | ${countVal(m['orders_timed_out'])} |`,
    `| Expected Rejections (409/429) | ${countVal(m['expected_rejections_409_429'])} (429: ${countVal(m['expected_rate_limited_429'])}) |`,
    `| Unexpected Error Rate | ${errRate} |`,
    `| Dropped Iterations | ${dropped} |`,
    '',
    '## Thresholds',
    '',
    '| Metric | Status |',
    '| :--- | :--- |',
  ];

  for (const [metricName, metricObj] of Object.entries(m)) {
    if (metricObj.thresholds) {
      for (const [expr, result] of Object.entries(metricObj.thresholds)) {
        lines.push(`| \`${metricName}\` (${expr}) | ${result.ok ? 'PASS' : 'FAIL'} |`);
      }
    }
  }

  const md = lines.join('\n') + '\n';
  const jsonPayload = JSON.stringify(
    {
      metadata: {
        scenario: scenarioName,
        scale: SCALE,
        runId: RUN_ID,
        gatewayUrl: GATEWAY_URL,
        timestamp: new Date().toISOString(),
      },
      summary: data,
    },
    null,
    2
  );

  return {
    stdout: md,
    [`${basePath}.md`]: md,
    [`${basePath}.json`]: jsonPayload,
  };
}
