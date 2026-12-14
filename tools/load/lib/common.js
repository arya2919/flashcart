import http from 'k6/http';
import { sleep } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

export const GATEWAY_URL = __ENV.GATEWAY_URL || 'http://127.0.0.1:8080';
export const RUN_ID = __ENV.RUN_ID || String(Date.now()).slice(-6);
export const SCALE = __ENV.SCALE || 'full';
export const SUMMARY_TREND_STATS = ['avg', 'min', 'med', 'max', 'p(90)', 'p(95)', 'p(99)'];

export const ordersAccepted202 = new Counter('orders_accepted_202');
export const ordersConfirmed = new Counter('orders_confirmed');
export const ordersCancelled = new Counter('orders_cancelled');
export const ordersTimedOut = new Counter('orders_timed_out');
export const orderE2eDuration = new Trend('order_e2e_duration', true);
export const expectedRejections409429 = new Counter('expected_rejections_409_429');
export const expectedRateLimited429 = new Counter('expected_rate_limited_429');
export const unexpectedErrors = new Rate('unexpected_errors');

export function loadFixtures() {
  const path = __ENV.FIXTURES_FILE || './.fixtures.json';
  const raw = open(path);
  return JSON.parse(raw);
}

export function makeUserId(scenario, vu, iter) {
  return `bench-${scenario}-${RUN_ID}-v${vu}-i${iter}`;
}

export function makeCartIdemKey(scenario, vu, iter) {
  return `bench-cart-${scenario}-${RUN_ID}-v${vu}-i${iter}`;
}

export function makeOrderIdemKey(scenario, vu, iter) {
  return `bench-ord-${scenario}-${RUN_ID}-v${vu}-i${iter}`;
}

/**
 * Classifies HTTP status codes without hiding unexpected failures.
 * Expected protective/business statuses (409, 429) increment dedicated counters
 * and do not trigger unexpected_errors; 5xx, transport errors (0), or other 4xx do.
 */
export function classifyResponse(res, allowedSuccessStatuses = [200]) {
  if (!res || res.status === 0) {
    unexpectedErrors.add(true);
    return 'error';
  }
  if (allowedSuccessStatuses.includes(res.status)) {
    unexpectedErrors.add(false);
    return 'ok';
  }
  if (res.status === 429) {
    expectedRejections409429.add(1);
    expectedRateLimited429.add(1);
    unexpectedErrors.add(false);
    return 'rate_limited';
  }
  if (res.status === 409) {
    expectedRejections409429.add(1);
    unexpectedErrors.add(false);
    return 'conflict';
  }
  unexpectedErrors.add(true);
  return 'error';
}

/**
 * Bounded ETag polling against GET /api/orders/{id}/status until terminal status
 * (Confirmed or Cancelled) or maxWaitSeconds is reached.
 */
export function pollOrderToTerminal(orderId, userId, startTimeMs, maxWaitSeconds = 30) {
  let etag = '';
  let polls = 0;
  const deadlineMs = startTimeMs + maxWaitSeconds * 1000;

  while (Date.now() < deadlineMs) {
    polls += 1;
    const headers = { 'X-User-Id': userId };
    if (etag) {
      headers['If-None-Match'] = etag;
    }
    const res = http.get(`${GATEWAY_URL}/api/orders/${orderId}/status`, {
      headers,
      tags: { endpoint: 'order_status' },
      timeout: '5s',
    });

    const cls = classifyResponse(res, [200, 304]);
    if (cls === 'ok' && res.status === 200) {
      const respEtag = res.headers['ETag'] || res.headers['Etag'] || res.headers['etag'];
      if (respEtag) {
        etag = respEtag;
      }
      let body = null;
      try {
        body = res.json();
      } catch (_) {
        body = null;
      }
      if (body && (body.status === 'Confirmed' || body.status === 'Cancelled')) {
        const elapsedMs = Date.now() - startTimeMs;
        orderE2eDuration.add(elapsedMs, { outcome: body.status });
        if (body.status === 'Confirmed') {
          ordersConfirmed.add(1);
        } else {
          ordersCancelled.add(1);
        }
        return { status: body.status, elapsedMs, polls };
      }
    }
    sleep(1);
  }

  ordersTimedOut.add(1);
  return { status: 'TimedOut', elapsedMs: Date.now() - startTimeMs, polls };
}
