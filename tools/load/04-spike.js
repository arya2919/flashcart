import http from 'k6/http';
import { sleep } from 'k6';
import {
  GATEWAY_URL,
  SCALE,
  SUMMARY_TREND_STATS,
  classifyResponse,
  loadFixtures,
  makeCartIdemKey,
  makeUserId,
} from './lib/common.js';
import { buildSummary } from './lib/summary.js';

const fixtures = loadFixtures();
const product = fixtures.checkoutProduct;

export const options = {
  summaryTrendStats: SUMMARY_TREND_STATS,
  stages: SCALE === 'smoke'
    ? [
        { duration: '2s', target: 3 },
        { duration: '3s', target: 15 },
        { duration: '4s', target: 15 },
        { duration: '3s', target: 3 },
      ]
    : [
        { duration: '15s', target: 10 },
        { duration: '10s', target: 300 },
        { duration: '30s', target: 300 },
        { duration: '30s', target: 10 },
      ],
  thresholds: {
    // 429 rate-limited responses are counted separately in expected_rate_limited_429
    // so unexpected_errors strictly catches 5xx / transport failures.
    unexpected_errors: ['rate<0.02'],
  },
};

export default function () {
  const roll = Math.random();
  if (roll < 0.5) {
    const res = http.get(`${GATEWAY_URL}/api/search?q=Benchmark&size=10`, {
      tags: { endpoint: 'search' },
      timeout: '5s',
    });
    classifyResponse(res, [200]);
  } else if (roll < 0.8) {
    const ids = fixtures.browseProductIds || [product.id];
    const pid = ids[Math.floor(Math.random() * ids.length)];
    const res = http.get(`${GATEWAY_URL}/api/catalog/products/${pid}`, {
      tags: { endpoint: 'product_detail' },
      timeout: '5s',
    });
    classifyResponse(res, [200]);
  } else {
    const userId = makeUserId('spk', __VU, __ITER);
    const res = http.post(
      `${GATEWAY_URL}/api/cart/items`,
      JSON.stringify({ productId: product.id, quantity: 1 }),
      {
        headers: {
          'Content-Type': 'application/json',
          'X-User-Id': userId,
          'Idempotency-Key': makeCartIdemKey('spk', __VU, __ITER),
        },
        tags: { endpoint: 'cart_add' },
        timeout: '5s',
      }
    );
    classifyResponse(res, [200, 201]);
  }
  sleep(0.1);
}

export function handleSummary(data) {
  return buildSummary('04-spike', data);
}
