import http from 'k6/http';
import { sleep } from 'k6';
import {
  GATEWAY_URL,
  SCALE,
  SUMMARY_TREND_STATS,
  classifyResponse,
  loadFixtures,
} from './lib/common.js';
import { buildSummary } from './lib/summary.js';

const fixtures = loadFixtures();

export const options = {
  summaryTrendStats: SUMMARY_TREND_STATS,
  stages: SCALE === 'smoke'
    ? [
        { duration: '3s', target: 5 },
        { duration: '5s', target: 5 },
        { duration: '2s', target: 0 },
      ]
    : [
        { duration: '30s', target: 200 },
        { duration: '2m', target: 200 },
        { duration: '15s', target: 0 },
      ],
  thresholds: {
    'http_req_duration{endpoint:search}': ['p(95)<500'],
    'http_req_duration{endpoint:product_detail}': ['p(95)<250'],
    unexpected_errors: ['rate<0.01'],
  },
};

export default function () {
  const roll = Math.random();
  if (roll < 0.7) {
    const terms = fixtures.searchTerms || ['Benchmark'];
    const q = terms[Math.floor(Math.random() * terms.length)];
    const res = http.get(`${GATEWAY_URL}/api/search?q=${encodeURIComponent(q)}&size=20`, {
      tags: { endpoint: 'search' },
      timeout: '5s',
    });
    classifyResponse(res, [200]);
  } else {
    const ids = fixtures.browseProductIds || [];
    const pid = ids[Math.floor(Math.random() * ids.length)];
    const res = http.get(`${GATEWAY_URL}/api/catalog/products/${pid}`, {
      tags: { endpoint: 'product_detail' },
      timeout: '5s',
    });
    classifyResponse(res, [200]);
  }
  sleep(0.2);
}

export function handleSummary(data) {
  return buildSummary('01-browse', data);
}
