import http from 'k6/http';
import {
  GATEWAY_URL,
  SCALE,
  SUMMARY_TREND_STATS,
  classifyResponse,
  loadFixtures,
  makeOrderIdemKey,
  makeUserId,
  ordersAccepted202,
  pollOrderToTerminal,
} from './lib/common.js';
import { buildSummary } from './lib/summary.js';

const fixtures = loadFixtures();
const hotItem = fixtures.hotItem;
const totalOrders = SCALE === 'smoke' ? Number(__ENV.HOT_ORDERS || 10) : Number(__ENV.HOT_ORDERS || 500);
const vus = SCALE === 'smoke' ? 5 : 50;

export const options = {
  summaryTrendStats: SUMMARY_TREND_STATS,
  scenarios: {
    hot_item_contention: {
      executor: 'shared-iterations',
      vus,
      iterations: totalOrders,
      maxDuration: SCALE === 'smoke' ? '60s' : '4m',
    },
  },
  thresholds: {
    'http_req_duration{endpoint:order_create}': ['p(95)<1000'],
    unexpected_errors: ['rate<0.01'],
  },
};

export default function () {
  // Unique logical user & stable idempotency key per iteration across all 500 orders
  const userId = makeUserId('hot', __VU, __ITER);
  const orderIdemKey = makeOrderIdemKey('hot', __VU, __ITER);

  const orderStartMs = Date.now();
  const res = http.post(
    `${GATEWAY_URL}/api/orders`,
    JSON.stringify({
      currency: hotItem.currency,
      items: [
        {
          productId: hotItem.id,
          quantity: 1,
          expectedUnitPriceCents: hotItem.priceCents,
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

  if (classifyResponse(res, [202, 200]) !== 'ok') {
    return;
  }

  if (res.status === 202) {
    ordersAccepted202.add(1);
  }

  let orderId = null;
  try {
    orderId = res.json('id');
  } catch (_) {
    orderId = null;
  }
  if (!orderId) {
    return;
  }

  pollOrderToTerminal(orderId, userId, orderStartMs, Number(__ENV.MAX_POLL_SECONDS || 35));
}

export function handleSummary(data) {
  return buildSummary('03-hot-item', data);
}
