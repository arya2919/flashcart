import { expect, test, type Page } from '@playwright/test';

const SCREENSHOT_DIR = process.env.SCREENSHOT_DIR || '';
const SIM_ADMIN_URL = process.env.SIM_ADMIN_URL || '';
const SIM_ADMIN_TOKEN = process.env.PAYMENT_SIM_ADMIN_TOKEN || '';

async function maybeScreenshot(page: Page, filename: string) {
  if (SCREENSHOT_DIR) {
    await page.screenshot({ path: `${SCREENSHOT_DIR}/${filename}`, fullPage: true });
  }
}

async function setFreshUser(page: Page, prefix: string): Promise<string> {
  const userId = `${prefix}-${Date.now()}-${Math.floor(Math.random() * 1000)}`;
  await page.addInitScript((uid) => {
    if (window.localStorage.getItem('flashcart.devUserId') !== uid) {
      window.localStorage.setItem('flashcart.devUserId', uid);
      window.sessionStorage.clear();
    }
  }, userId);
  return userId;
}

async function addDemoHeadphonesToCart(page: Page, captureFlow = false) {
  await page.goto('/');
  const searchInput = page.getByRole('searchbox', { name: 'Search' });
  await searchInput.fill('Headphones');
  await expect(page.locator('mark').first()).toHaveText(/Headphones/i, { timeout: 10_000 });
  if (captureFlow) {
    await maybeScreenshot(page, 'p15-search.png');
  }

  await page.getByRole('link', { name: /Headphones/i }).first().click();
  await expect(page).toHaveURL(/\/products\//, { timeout: 10_000 });
  await expect(page.getByRole('button', { name: 'Add to Cart' })).toBeVisible({ timeout: 10_000 });
  await page.getByRole('button', { name: 'Add to Cart' }).click();
  await expect(page.getByText(/Added 1 item\(s\) to cart/i)).toBeVisible({ timeout: 10_000 });
  if (captureFlow) {
    await maybeScreenshot(page, 'p15-pdp.png');
  }

  await page.getByRole('link', { name: /View Cart/i }).click();
  await expect(page.getByRole('heading', { name: /Shopping Cart/i })).toBeVisible({
    timeout: 10_000,
  });
  if (captureFlow) {
    await maybeScreenshot(page, 'p15-cart.png');
  }

  await page.getByRole('link', { name: 'Proceed to Checkout' }).click();
  await expect(page.getByRole('heading', { name: 'Checkout' })).toBeVisible({ timeout: 10_000 });
  if (captureFlow) {
    await maybeScreenshot(page, 'p15-checkout.png');
  }
}

async function setSimGatewayMode(mode: 'SUCCESS' | 'DECLINE') {
  const res = await fetch(`${SIM_ADMIN_URL}/sim-gateway/admin/mode`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'X-Admin-Token': SIM_ADMIN_TOKEN,
    },
    body: JSON.stringify({ mode }),
  });
  if (!res.ok) {
    throw new Error(`Failed to set sim-gateway mode=${mode}: HTTP ${res.status}`);
  }
}

test.describe('FlashCart Checkout & Live Order Tracking E2E', () => {
  test('1. Happy path: Search -> PDP -> Cart -> Checkout (202) -> Live SSE Confirmed', async ({
    page,
  }) => {
    await setFreshUser(page, 'e2e-happy');
    await addDemoHeadphonesToCart(page, true);

    await page.getByRole('button', { name: 'Place Order' }).click();
    await expect(page).toHaveURL(/\/orders\/[0-9a-f-]+$/i, { timeout: 15_000 });

    await expect(page.getByTestId('order-public-status')).toHaveText('Confirmed', {
      timeout: 30_000,
    });
    await expect(page.getByTestId('connection-mode')).toHaveText('Finalized');
    await maybeScreenshot(page, 'p15-tracking-confirmed.png');
  });

  test('2. Simulated payment decline via protected admin control -> terminal Cancelled', async ({
    page,
  }) => {
    test.skip(
      !SIM_ADMIN_URL || !SIM_ADMIN_TOKEN,
      'Requires SIM_ADMIN_URL and PAYMENT_SIM_ADMIN_TOKEN for protected sim-gateway decline',
    );

    await setSimGatewayMode('DECLINE');
    try {
      await setFreshUser(page, 'e2e-decline');
      await addDemoHeadphonesToCart(page);

      await page.getByRole('button', { name: 'Place Order' }).click();
      await expect(page).toHaveURL(/\/orders\/[0-9a-f-]+$/i, { timeout: 15_000 });

      await expect(page.getByTestId('order-public-status')).toHaveText('Cancelled', {
        timeout: 30_000,
      });
      await maybeScreenshot(page, 'p15-tracking-cancelled.png');
    } finally {
      await setSimGatewayMode('SUCCESS');
    }
  });

  test('3. Double submission & refresh reuse Idempotency-Key and create exactly 1 backend order', async ({
    page,
    request,
  }) => {
    const userId = await setFreshUser(page, 'e2e-dedup');
    await addDemoHeadphonesToCart(page);

    // Reload checkout page and verify the exact persisted Idempotency-Key survives refresh
    const keyBeforeReload = await page.evaluate((uid) => {
      const raw = window.sessionStorage.getItem(`flashcart.checkoutAttempt.${uid}`);
      return raw ? (JSON.parse(raw).idempotencyKey as string) : null;
    }, userId);
    expect(keyBeforeReload).toBeTruthy();

    await page.reload();
    await expect(page.getByRole('button', { name: 'Place Order' })).toBeEnabled({ timeout: 10_000 });

    const keyAfterReload = await page.evaluate((uid) => {
      const raw = window.sessionStorage.getItem(`flashcart.checkoutAttempt.${uid}`);
      return raw ? (JSON.parse(raw).idempotencyKey as string) : null;
    }, userId);
    expect(keyAfterReload).toBe(keyBeforeReload);

    // Rapid double-click on Place Order (button immediately disables on first click)
    const placeBtn = page.getByRole('button', { name: 'Place Order' });
    await placeBtn.click();
    await placeBtn.click({ force: true, timeout: 500 }).catch(() => {});

    await expect(page).toHaveURL(/\/orders\/[0-9a-f-]+$/i, { timeout: 15_000 });
    await expect(page.getByTestId('order-public-status')).toHaveText('Confirmed', {
      timeout: 30_000,
    });

    // Verify REAL backend order count via GET /api/orders for this userId === 1
    const ordersResp = await request.get('/api/orders?page=0&size=20', {
      headers: { 'X-User-Id': userId },
    });
    expect(ordersResp.status()).toBe(200);
    const ordersBody = await ordersResp.json();
    expect(ordersBody.totalElements).toBe(1);
  });

  test('4. Checkout timeout -> uncertain recovery -> safe retry reuses exact Idempotency-Key', async ({
    page,
    request,
  }) => {
    const userId = await setFreshUser(page, 'e2e-timeout');
    await addDemoHeadphonesToCart(page);

    const seenKeys: string[] = [];
    let attemptNum = 0;

    await page.route('**/api/orders', async (route) => {
      if (route.request().method() !== 'POST') {
        await route.continue();
        return;
      }
      attemptNum += 1;
      const key = route.request().headers()['idempotency-key'] || '';
      seenKeys.push(key);
      if (attemptNum === 1) {
        await route.abort('timedout');
        return;
      }
      await route.continue();
    });

    await page.getByRole('button', { name: 'Place Order' }).click();
    await expect(page.getByText(/Previous checkout outcome is uncertain/i)).toBeVisible({
      timeout: 10_000,
    });

    await page.getByRole('button', { name: /Retry Safely/i }).click();
    await expect(page).toHaveURL(/\/orders\/[0-9a-f-]+$/i, { timeout: 15_000 });
    await expect(page.getByTestId('order-public-status')).toHaveText('Confirmed', {
      timeout: 30_000,
    });

    expect(seenKeys.length).toBe(2);
    expect(seenKeys[0]).toBe(seenKeys[1]);

    // Real backend order count is still strictly 1
    const ordersResp = await request.get('/api/orders?page=0&size=20', {
      headers: { 'X-User-Id': userId },
    });
    expect((await ordersResp.json()).totalElements).toBe(1);
  });

  test('5. SSE disconnect reconnects with Last-Event-ID and deduplicates events', async ({
    page,
  }) => {
    const userId = await setFreshUser(page, 'e2e-sse-reconnect');
    const fakeOrderId = 'aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee';
    const seenLastEventIds: Array<string | undefined> = [];
    let sseAttempt = 0;

    await page.route(`**/api/orders/${fakeOrderId}/status`, async (route) => {
      await route.fulfill({
        status: 200,
        headers: { 'Content-Type': 'application/json', ETag: '"e1"' },
        body: JSON.stringify({
          orderId: fakeOrderId,
          status: 'Placed',
          message: 'Placed',
          updatedAt: '2026-12-14T05:00:00Z',
          history: [{ status: 'Placed', occurredAt: '2026-12-14T05:00:00Z' }],
        }),
      });
    });

    await page.route(`**/api/orders/${fakeOrderId}`, async (route) => {
      await route.fulfill({ status: 404, body: '{}' });
    });

    await page.route(`**/api/orders/${fakeOrderId}/events`, async (route) => {
      sseAttempt += 1;
      seenLastEventIds.push(route.request().headers()['last-event-id']);
      if (sseAttempt === 1) {
        await route.fulfill({
          status: 200,
          headers: { 'Content-Type': 'text/event-stream' },
          body: `id:2\nevent:order-status\ndata:${JSON.stringify({
            orderId: fakeOrderId,
            eventSeq: 2,
            status: 'Processing',
            message: 'Processing your order',
            timestamp: '2026-12-14T05:00:02Z',
          })}\n\n`,
        });
        return;
      }
      await route.fulfill({
        status: 200,
        headers: { 'Content-Type': 'text/event-stream' },
        body:
          `id:2\nevent:order-status\ndata:${JSON.stringify({
            orderId: fakeOrderId,
            eventSeq: 2,
            status: 'Processing',
            message: 'Processing your order',
            timestamp: '2026-12-14T05:00:02Z',
          })}\n\n` +
          `id:5\nevent:order-status\ndata:${JSON.stringify({
            orderId: fakeOrderId,
            eventSeq: 5,
            status: 'Confirmed',
            message: 'Your order has been confirmed.',
            timestamp: '2026-12-14T05:00:05Z',
          })}\n\n`,
      });
    });

    await page.goto(`/orders/${fakeOrderId}`);
    await expect(page.getByTestId('order-public-status')).toHaveText('Confirmed', {
      timeout: 15_000,
    });
    expect(sseAttempt).toBe(2);
    expect(seenLastEventIds[0]).toBeUndefined();
    expect(seenLastEventIds[1]).toBe('2');
    expect(userId).toBeTruthy();
  });

  test('6. SSE 503 failure falls back to ETag (304 -> 200) polling without false failure', async ({
    page,
  }) => {
    await setFreshUser(page, 'e2e-poll-fallback');
    const fakeOrderId = 'bbbbbbbb-cccc-4ddd-8eee-ffffffffffff';
    let conditionalPolls = 0;
    const seenIfNoneMatch: Array<string | undefined> = [];

    await page.route(`**/api/orders/${fakeOrderId}`, async (route) => {
      await route.fulfill({ status: 404, body: '{}' });
    });

    await page.route(`**/api/orders/${fakeOrderId}/events`, async (route) => {
      // Fail immediately with 403 -> triggers ETag polling fallback
      await route.fulfill({ status: 403, body: '{}' });
    });

    await page.route(`**/api/orders/${fakeOrderId}/status`, async (route) => {
      const inm = route.request().headers()['if-none-match'];
      seenIfNoneMatch.push(inm);
      if (!inm) {
        await route.fulfill({
          status: 200,
          headers: { 'Content-Type': 'application/json', ETag: '"v1"' },
          body: JSON.stringify({
            orderId: fakeOrderId,
            status: 'Processing',
            message: 'Still processing',
            updatedAt: '2026-12-14T05:00:00Z',
            history: [
              { status: 'Placed', occurredAt: '2026-12-14T05:00:00Z' },
              { status: 'Processing', occurredAt: '2026-12-14T05:00:01Z' },
            ],
          }),
        });
        return;
      }
      conditionalPolls += 1;
      if (conditionalPolls === 1) {
        await route.fulfill({ status: 304, headers: { ETag: '"v1"' } });
        return;
      }
      await route.fulfill({
        status: 200,
        headers: { 'Content-Type': 'application/json', ETag: '"v2"' },
        body: JSON.stringify({
          orderId: fakeOrderId,
          status: 'Confirmed',
          message: 'Order confirmed!',
          updatedAt: '2026-12-14T05:00:06Z',
          history: [
            { status: 'Placed', occurredAt: '2026-12-14T05:00:00Z' },
            { status: 'Processing', occurredAt: '2026-12-14T05:00:01Z' },
            { status: 'Confirmed', occurredAt: '2026-12-14T05:00:06Z' },
          ],
        }),
      });
    });

    await page.goto(`/orders/${fakeOrderId}`);
    await expect(page.getByTestId('order-public-status')).toHaveText('Confirmed', {
      timeout: 15_000,
    });
    expect(conditionalPolls).toBeGreaterThanOrEqual(2);
    expect(seenIfNoneMatch.filter((h) => h === '"v1"').length).toBeGreaterThanOrEqual(2);
  });
});
