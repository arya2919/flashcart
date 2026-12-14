async function fetchJson(url, opts) {
  const res = await fetch(url, opts);
  const data = await res.json();
  if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
  return data;
}

function escapeHtml(s) {
  return String(s ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;');
}

async function refreshHealth() {
  const data = await fetchJson('/console-api/health');
  document.getElementById('health-ts').textContent = `Checked ${new Date(data.checkedAt).toLocaleTimeString()}`;

  document.getElementById('links-row').innerHTML = data.links
    .map(
      (l) =>
        `<a class="tool-link" href="${escapeHtml(l.url)}" target="_blank" rel="noreferrer">
          <span class="dot ${l.reachable ? 'up' : 'down'}"></span>${escapeHtml(l.name)}
        </a>`,
    )
    .join('');

  document.getElementById('health-grid').innerHTML = data.services
    .map(
      (s) =>
        `<div class="health-card">
          <div>
            <div class="health-name">${escapeHtml(s.name)}</div>
            <div class="health-port">Port ${escapeHtml(s.portLabel)} · ${s.latencyMs}ms</div>
          </div>
          <span class="badge ${s.status === 'UP' ? 'up' : 'down'}">${escapeHtml(s.status)}</span>
        </div>`,
    )
    .join('');
}

async function refreshMetrics() {
  const m = await fetchJson('/console-api/metrics');
  const srcEl = document.getElementById('metrics-source');
  srcEl.textContent = `Source: ${m.source}`;
  srcEl.className = `badge ${m.source === 'unavailable' ? 'down' : 'up'}`;
  document.getElementById('metrics-note').textContent = m.note || '';

  const fmt = (v, suffix = '') => (v === null || v === undefined ? 'N/A' : `${v}${suffix}`);
  const hitPct =
    m.cartCacheHitRatio !== null && m.cartCacheHitRatio !== undefined
      ? `${(m.cartCacheHitRatio * 100).toFixed(2)}%`
      : 'N/A';

  const chargesStr =
    Object.keys(m.paymentChargesTotal || {}).length > 0
      ? Object.entries(m.paymentChargesTotal)
          .map(([k, v]) => `${k}: ${v}`)
          .join(', ')
      : 'N/A';

  const cards = [
    {
      label: m.source === 'prometheus' ? 'Gateway Throughput (5m)' : 'Gateway Total Requests',
      value: fmt(m.gatewayThroughputRps, m.source === 'prometheus' ? ' req/s' : ''),
    },
    {
      label: m.source === 'prometheus' ? 'Gateway p95 Latency' : 'Gateway Mean Latency',
      value: fmt(m.gatewayP95Ms, ' ms'),
    },
    { label: 'Cart Cache Hit Ratio', value: hitPct },
    { label: 'Outbox Pending Events', value: fmt(m.outboxPendingTotal) },
    { label: 'Kafka Max Consumer Lag', value: fmt(m.kafkaMaxConsumerLag) },
    { label: 'Payment Duplicates Prevented', value: fmt(m.paymentDuplicatesPrevented) },
    { label: 'Payment Charges by Result', value: chargesStr },
  ];

  document.getElementById('metrics-grid').innerHTML = cards
    .map(
      (c) =>
        `<div class="metric-card">
          <div class="metric-label">${escapeHtml(c.label)}</div>
          <div class="metric-value">${escapeHtml(c.value)}</div>
        </div>`,
    )
    .join('');
}

function renderTimeline(t) {
  const historyRows = (t.statusHistory || [])
    .map(
      (h) =>
        `<tr><td>${escapeHtml(h.previousStatus || '—')} &rarr; <strong>${escapeHtml(h.newStatus)}</strong></td><td>${escapeHtml(h.reason || '—')}</td><td>${escapeHtml(h.changedBy || '—')}</td><td>${escapeHtml(h.createdAt)}</td></tr>`,
    )
    .join('');
  const outboxRows = (t.outboxEvents || [])
    .map(
      (o) =>
        `<tr><td>${escapeHtml(o.eventType)}</td><td>${escapeHtml(o.createdAt)}</td><td>${escapeHtml(o.publishedAt || 'pending')}</td></tr>`,
    )
    .join('');

  document.getElementById('timeline-view').innerHTML = `
    <p>
      <strong>Order:</strong> <code>${escapeHtml(t.orderId)}</code> ·
      <strong>Internal:</strong> <span class="badge ${t.internalStatus === 'CONFIRMED' ? 'up' : 'warn'}">${escapeHtml(t.internalStatus)}</span> ·
      <strong>Public:</strong> ${escapeHtml(t.publicStatus)} ·
      <strong>Saga:</strong> ${escapeHtml(t.saga?.status)} (${escapeHtml(t.saga?.currentStep)}) ·
      <strong>Correlation:</strong> <code>${escapeHtml(t.saga?.correlationId || '—')}</code>
    </p>
    <h4>Status &amp; Compensation History</h4>
    <table class="timeline-table">
      <thead><tr><th>Transition</th><th>Reason</th><th>Actor</th><th>Timestamp</th></tr></thead>
      <tbody>${historyRows}</tbody>
    </table>
    <h4>Transactional Outbox Commands</h4>
    <table class="timeline-table">
      <thead><tr><th>Event Type</th><th>Created</th><th>Published</th></tr></thead>
      <tbody>${outboxRows}</tbody>
    </table>
  `;
}

async function loadTimeline(orderId) {
  document.getElementById('timeline-order-id').value = orderId;
  document.getElementById('timeline-view').textContent = `Loading timeline for ${orderId}...`;
  try {
    const t = await fetchJson(`/console-api/timeline/${encodeURIComponent(orderId)}`);
    renderTimeline(t);
  } catch (err) {
    document.getElementById('timeline-view').textContent = `Error: ${err.message}`;
  }
}

document.querySelectorAll('[data-demo]').forEach((btn) => {
  btn.addEventListener('click', async () => {
    const demo = btn.getAttribute('data-demo');
    const out = document.getElementById(`out-${demo}`);
    out.classList.add('visible');
    out.textContent = 'Running live demonstration against FlashCart...';
    document.querySelectorAll('[data-demo]').forEach((b) => (b.disabled = true));
    try {
      const result = await fetchJson(`/console-api/demos/${demo}`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: '{}',
      });
      const summary = { ...result };
      if (summary.timeline) {
        renderTimeline(summary.timeline);
        document.getElementById('timeline-order-id').value = result.orderId || '';
        delete summary.timeline;
      } else if (result.winnerOrderId || result.orderId) {
        await loadTimeline(result.winnerOrderId || result.orderId);
      }
      out.textContent = JSON.stringify(summary, null, 2);
      await refreshMetrics();
    } catch (err) {
      out.textContent = `Error: ${err.message}`;
    } finally {
      document.querySelectorAll('[data-demo]').forEach((b) => (b.disabled = false));
    }
  });
});

document.getElementById('btn-load-timeline').addEventListener('click', () => {
  const id = document.getElementById('timeline-order-id').value.trim();
  if (id) void loadTimeline(id);
});

document.getElementById('btn-run-audit').addEventListener('click', async () => {
  const prefix = document.getElementById('audit-prefix').value;
  const view = document.getElementById('audit-view');
  view.textContent = `Running read-only consistency audit (--sku-prefix ${prefix})...`;
  try {
    const res = await fetchJson('/console-api/audit', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ skuPrefix: prefix }),
    });
    const rows = res.rules
      .map(
        (r) =>
          `<tr><td><span class="badge ${r.status === 'PASS' ? 'up' : 'down'}">${r.status}</span></td><td>${escapeHtml(r.rule)}</td><td>${r.discrepancies}</td></tr>`,
      )
      .join('');
    view.innerHTML = `
      <p><strong>Audit Result:</strong> <span class="badge ${res.passed ? 'up' : 'down'}">${res.passed ? 'ALL RULES PASSED' : 'FAILED'}</span> (exit=${res.exitCode}, prefix=${escapeHtml(res.skuPrefix)})</p>
      <table class="audit-table">
        <thead><tr><th>Status</th><th>Rule</th><th>Discrepancies</th></tr></thead>
        <tbody>${rows}</tbody>
      </table>
    `;
  } catch (err) {
    view.textContent = `Error: ${err.message}`;
  }
});

document.getElementById('btn-refresh-all').addEventListener('click', () => {
  void refreshHealth();
  void refreshMetrics();
});

void refreshHealth();
void refreshMetrics();
