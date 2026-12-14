import http from 'k6/http';
import { sleep } from 'k6';
import {
  GATEWAY_URL,
  SCALE,
  SUMMARY_TREND_STATS,
  classifyResponse,
  loadFixtures,
  makeCartIdemKey,
  makeOrderIdemKey,
  makeUserId,
  ordersAccepted202,
  pollOrderToTerminal,
} from './lib/common.js';
import { buildSummary } from './lib/summary.js';

const fixtures = loadFixtures();
const product = fixtures.checkoutProduct;

export const options = {
  summaryTrendStats: SUMMARY_TREND_STATS,
  scenarios: {
    checkout_ramp: {
      executor: 'ramping-vus',
      startVUs: SCALE === 'smoke' ? 1 : 10,
      stages: SCALE === 'smoke'
        ? [
            { duration: '3s', target: 2 },
            { duration: '6s', target: 2 },
            { duration: '2s', target: 0 },
          ]
        : [
            { duration: '5m', target: 100 },
            { duration: '30s', target: 0 },
          ],
    },
  },
  thresholds: {
    'http_req_duration{endpoint:cart_add}': ['p(95)<500'],
    'http_req_duration{endpoint:order_create}': ['p(95)<500'],
    order_e2e_duration: ['p(95)<15000'],
    unexpected_errors: ['rate<0.01'],
  },
};

export default function () {
  const userId = makeUserId('chk', __VU, __ITER);
  const cartIdemKey = makeCartIdemKey('chk', __VU, __ITER);
  const orderIdemKey = makeOrderIdemKey('chk', __VU, __ITER);

  // 1. Add item to cart with stable Idempotency-Key
  const cartRes = http.post(
    `${GATEWAY_URL}/api/cart/items`,
    JSON.stringify({ productId: product.id, quantity: 1 }),
    {
      headers: {
        'Content-Type': 'application/json',
        'X-User-Id': userId,
        'Idempotency-Key': cartIdemKey,
      },
      tags: { endpoint: 'cart_add' },
      timeout: '5s',
    }
  );
  if (classifyResponse(cartRes, [200, 201]) !== 'ok') {
    sleep(0.5);
    return;
  }

  // 2. Create order using authoritative expected price & currency and stable Idempotency-Key
  const orderStartMs = Date.now();
  const orderRes = http.post(
    `${GATEWAY_URL}/api/orders`,
    JSON.stringify({
      currency: product.currency,
      items: [
        {
          productId: product.id,
          quantity: 1,
          expectedUnitPriceCents: product.priceCents,
        },
      ],
    }),
    {
      headers: {
        'Content-Type': 'application/json',
        'X-User-Id': userId,
        'Idempotency-Key': orderIdemKey,
      },
      tags: { endpoint: 'order_create' },
      timeout: '5s',
    }
  );

  if (classifyResponse(orderRes, [202, 200]) !== 'ok') {
    sleep(0.5);
    return;
  }

  if (orderRes.status === 202) {
    ordersAccepted202.add(1);
  }

  let orderId = null;
  try {
    orderId = orderRes.json('id');
  } catch (_) {
    orderId = null;
  }
  if (!orderId) {
    return;
  }

  // 3. Track terminal status via bounded ETag polling (separates 202 acceptance from Confirmed outcome)
  pollOrderToTerminal(orderId, userId, orderStartMs, Number(__ENV.MAX_POLL_SECONDS || 30));
  sleep(0.5);
}

export function handleSummary(data) {
  return buildSummary('02-checkout', data);
}
