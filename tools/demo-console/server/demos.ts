import crypto from 'node:crypto';
import type { ConsoleConfig } from './config.js';

export class DemoBusyError extends Error {
  constructor() {
    super('Another live demonstration is currently running. Please wait for it to finish.');
    this.name = 'DemoBusyError';
  }
}

export class DemoMutex {
  private locked = false;

  async runExclusive<T>(fn: () => Promise<T>): Promise<T> {
    if (this.locked) {
      throw new DemoBusyError();
    }
    this.locked = true;
    try {
      return await fn();
    } finally {
      this.locked = false;
    }
  }
}

export const globalDemoMutex = new DemoMutex();

async function ensureDemoCategory(config: ConsoleConfig): Promise<string> {
  const listRes = await fetch(`${config.gatewayUrl}/api/catalog/categories`);
  if (listRes.ok) {
    const cats = (await listRes.json()) as Array<{ id: string; slug: string }>;
    const existing = cats.find((c) => c.slug === 'demo-console');
    if (existing) return existing.id;
  }
  const createRes = await fetch(`${config.gatewayUrl}/api/catalog/categories`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'Idempotency-Key': 'demo-console-cat-v1',
    },
    body: JSON.stringify({ name: 'Demo Console Fixtures', slug: 'demo-console' }),
  });
  if (!createRes.ok) {
    throw new Error(`Failed to create demo category: HTTP ${createRes.status}`);
  }
  const created = (await createRes.json()) as { id: string };
  return created.id;
}

async function provisionIsolatedDemoProduct(
  config: ConsoleConfig,
  sku: string,
  name: string,
  priceCents: number,
  onHand: number,
): Promise<{ productId: string; sku: string }> {
  const categoryId = await ensureDemoCategory(config);
  const prodRes = await fetch(`${config.gatewayUrl}/api/catalog/products`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'Idempotency-Key': `demo-prod-${sku}`,
    },
    body: JSON.stringify({
      sku,
      name,
      description: `Isolated Engineering Demo Console fixture (${sku})`,
      priceCents,
      currency: 'USD',
      categoryId,
    }),
  });
  if (!prodRes.ok) {
    throw new Error(`Failed to create demo product ${sku}: HTTP ${prodRes.status}`);
  }
  const prod = (await prodRes.json()) as { id: string };

  const invRes = await fetch(`${config.inventoryUrl}/inventory/${encodeURIComponent(sku)}`, {
    method: 'PUT',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ onHand }),
  });
  if (!invRes.ok) {
    throw new Error(`Failed to provision inventory for ${sku}: HTTP ${invRes.status}`);
  }
  return { productId: prod.id, sku };
}

async function getInventoryStock(
  config: ConsoleConfig,
  sku: string,
): Promise<{ sku: string; onHand: number; reserved: number; available: number }> {
  const res = await fetch(`${config.inventoryUrl}/inventory/${encodeURIComponent(sku)}`);
  if (!res.ok) {
    throw new Error(`Failed to read inventory for ${sku}: HTTP ${res.status}`);
  }
  return (await res.json()) as { sku: string; onHand: number; reserved: number; available: number };
}

async function waitForOrderTerminal(
  config: ConsoleConfig,
  orderId: string,
  userId: string,
  maxSeconds = 45,
): Promise<{ status: string; message: string; updatedAt: string }> {
  for (let i = 0; i < maxSeconds; i++) {
    const res = await fetch(`${config.gatewayUrl}/api/orders/${encodeURIComponent(orderId)}/status`, {
      headers: { 'X-User-Id': userId },
    });
    if (res.ok) {
      const body = (await res.json()) as { status: string; message: string; updatedAt: string };
      if (body.status === 'Confirmed' || body.status === 'Cancelled') {
        return body;
      }
    }
    await new Promise((r) => setTimeout(r, 1000));
  }
  return { status: 'Timeout', message: `Did not reach terminal within ${maxSeconds}s`, updatedAt: new Date().toISOString() };
}

export async function setSimGatewayMode(
  config: ConsoleConfig,
  mode: 'SUCCESS' | 'DECLINE' | 'CHARGE_BEFORE_TIMEOUT',
): Promise<void> {
  if (!config.paymentSimAdminToken) {
    throw new Error('PAYMENT_SIM_ADMIN_TOKEN is not configured in the local demo console.');
  }
  const res = await fetch(`${config.paymentUrl}/sim-gateway/admin/mode`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'X-Admin-Token': config.paymentSimAdminToken,
    },
    body: JSON.stringify({ mode }),
  });
  if (!res.ok) {
    throw new Error(`Failed to set sim-gateway mode=${mode}: HTTP ${res.status}`);
  }
}

export async function fetchAdminOrderTimeline(config: ConsoleConfig, orderId: string) {
  if (!config.orderAdminToken) {
    throw new Error('ORDER_ADMIN_TOKEN is not configured in the local demo console.');
  }
  const res = await fetch(`${config.orderUrl}/orders/${encodeURIComponent(orderId)}/timeline`, {
    headers: { 'X-Admin-Token': config.orderAdminToken },
  });
  if (!res.ok) {
    throw new Error(`Failed to fetch timeline for ${orderId}: HTTP ${res.status}`);
  }
  return await res.json();
}

export async function runLastItemDemo(config: ConsoleConfig, requestedContenders = 15) {
  const contenders = Math.min(30, Math.max(5, Math.floor(requestedContenders)));
  return globalDemoMutex.runExclusive(async () => {
    const runId = Date.now().toString(36).toUpperCase();
    const sku = `DEMO-LAST-${runId}`;
    const { productId } = await provisionIsolatedDemoProduct(
      config,
      sku,
      `Last-Item Demo ${runId}`,
      2499,
      1,
    );

    const startedAt = Date.now();
    // Fire N concurrent unique orders directly at order-service (bypasses gateway 2 req/s per-IP burst cap
    // while using real order-service POST /orders, Kafka, inventory-service conditional UPDATE, and payment-service)
    const submissions = await Promise.all(
      Array.from({ length: contenders }, async (_, idx) => {
        const userId = `demo-last-${runId}-${idx}`;
        const key = `demo-last-key-${runId}-${idx}`;
        const res = await fetch(`${config.orderUrl}/orders`, {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            'X-User-Id': userId,
            'Idempotency-Key': key,
          },
          body: JSON.stringify({
            expectedCurrency: 'USD',
            items: [{ productId, quantity: 1, expectedUnitPriceCents: 2499 }],
          }),
        });
        const body = res.ok ? ((await res.json()) as { id: string }) : null;
        return { httpStatus: res.status, orderId: body?.id ?? null, userId };
      }),
    );

    const accepted = submissions.filter((s) => s.orderId !== null) as Array<{
      httpStatus: number;
      orderId: string;
      userId: string;
    }>;

    const outcomes = await Promise.all(
      accepted.map(async (entry) => {
        const terminal = await waitForOrderTerminal(config, entry.orderId, entry.userId, 45);
        return { ...entry, finalStatus: terminal.status };
      }),
    );

    const confirmed = outcomes.filter((o) => o.finalStatus === 'Confirmed');
    const cancelled = outcomes.filter((o) => o.finalStatus === 'Cancelled');
    const finalStock = await getInventoryStock(config, sku);

    return {
      demo: 'last-item-concurrency',
      sku,
      productId,
      initialStock: 1,
      contenders,
      acceptedCount: accepted.length,
      confirmedCount: confirmed.length,
      cancelledCount: cancelled.length,
      oversold: Math.max(0, confirmed.length - 1),
      durationMs: Date.now() - startedAt,
      finalStock,
      winnerOrderId: confirmed[0]?.orderId ?? null,
      sampleLoserOrderId: cancelled[0]?.orderId ?? null,
    };
  });
}

export async function runDuplicatePreventionDemo(config: ConsoleConfig, attempts = 10) {
  const count = Math.min(20, Math.max(3, Math.floor(attempts)));
  return globalDemoMutex.runExclusive(async () => {
    const runId = Date.now().toString(36).toUpperCase();
    const sku = `DEMO-DUP-${runId}`;
    const { productId } = await provisionIsolatedDemoProduct(
      config,
      sku,
      `Duplicate Guard Demo ${runId}`,
      1999,
      10,
    );

    const sharedUser = `demo-dup-${runId}`;
    const sharedKey = `demo-dup-key-${crypto.randomUUID()}`;
    const startedAt = Date.now();

    const responses = await Promise.all(
      Array.from({ length: count }, async () => {
        const res = await fetch(`${config.orderUrl}/orders`, {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            'X-User-Id': sharedUser,
            'Idempotency-Key': sharedKey,
          },
          body: JSON.stringify({
            expectedCurrency: 'USD',
            items: [{ productId, quantity: 1, expectedUnitPriceCents: 1999 }],
          }),
        });
        const body = res.ok ? ((await res.json()) as { id: string }) : null;
        return { httpStatus: res.status, orderId: body?.id ?? null };
      }),
    );

    const distinctOrderIds = [...new Set(responses.map((r) => r.orderId).filter(Boolean))] as string[];
    const orderId = distinctOrderIds[0] ?? null;
    const terminal = orderId
      ? await waitForOrderTerminal(config, orderId, sharedUser, 45)
      : { status: 'None', message: 'No order created', updatedAt: new Date().toISOString() };
    const finalStock = await getInventoryStock(config, sku);

    const statusCounts: Record<string, number> = {};
    for (const r of responses) {
      const k = String(r.httpStatus);
      statusCounts[k] = (statusCounts[k] ?? 0) + 1;
    }

    return {
      demo: 'duplicate-prevention',
      sku,
      idempotencyKey: sharedKey,
      concurrentAttempts: count,
      httpStatusCounts: statusCounts,
      distinctOrdersCreated: distinctOrderIds.length,
      orderId,
      finalStatus: terminal.status,
      initialStock: 10,
      finalStock,
      unitsDeducted: 10 - finalStock.onHand,
      durationMs: Date.now() - startedAt,
    };
  });
}

export async function runPaymentDeclineDemo(config: ConsoleConfig) {
  return globalDemoMutex.runExclusive(async () => {
    const runId = Date.now().toString(36).toUpperCase();
    const sku = `DEMO-DEC-${runId}`;
    const { productId } = await provisionIsolatedDemoProduct(
      config,
      sku,
      `Decline Compensation Demo ${runId}`,
      3499,
      10,
    );

    const userId = `demo-dec-${runId}`;
    const key = `demo-dec-key-${runId}`;
    const startedAt = Date.now();

    await setSimGatewayMode(config, 'DECLINE');
    try {
      const res = await fetch(`${config.gatewayUrl}/api/orders`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'X-User-Id': userId,
          'Idempotency-Key': key,
        },
        body: JSON.stringify({
          expectedCurrency: 'USD',
          items: [{ productId, quantity: 2, expectedUnitPriceCents: 3499 }],
        }),
      });
      if (!res.ok) {
        throw new Error(`Order create failed: HTTP ${res.status}`);
      }
      const order = (await res.json()) as { id: string };
      const terminal = await waitForOrderTerminal(config, order.id, userId, 45);
      const finalStock = await getInventoryStock(config, sku);
      const timeline = await fetchAdminOrderTimeline(config, order.id);

      return {
        demo: 'payment-decline-compensation',
        sku,
        orderId: order.id,
        quantityRequested: 2,
        finalStatus: terminal.status,
        initialStock: 10,
        finalStock,
        stockRestored: finalStock.onHand === 10 && finalStock.reserved === 0,
        durationMs: Date.now() - startedAt,
        timeline,
      };
    } finally {
      await setSimGatewayMode(config, 'SUCCESS');
    }
  });
}

export async function runPaymentTimeoutRecoveryDemo(config: ConsoleConfig) {
  return globalDemoMutex.runExclusive(async () => {
    const runId = Date.now().toString(36).toUpperCase();
    const sku = `DEMO-TMO-${runId}`;
    const { productId } = await provisionIsolatedDemoProduct(
      config,
      sku,
      `Timeout Recovery Demo ${runId}`,
      4999,
      10,
    );

    const userId = `demo-tmo-${runId}`;
    const key = `demo-tmo-key-${runId}`;
    const startedAt = Date.now();

    await setSimGatewayMode(config, 'CHARGE_BEFORE_TIMEOUT');
    try {
      const res = await fetch(`${config.gatewayUrl}/api/orders`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'X-User-Id': userId,
          'Idempotency-Key': key,
        },
        body: JSON.stringify({
          expectedCurrency: 'USD',
          items: [{ productId, quantity: 1, expectedUnitPriceCents: 4999 }],
        }),
      });
      if (!res.ok) {
        throw new Error(`Order create failed: HTTP ${res.status}`);
      }
      const order = (await res.json()) as { id: string };
      // Allow time for 2s gateway timeout -> UNKNOWN -> 15s reconciliation sweeper -> CAPTURED -> CONFIRMED
      const terminal = await waitForOrderTerminal(config, order.id, userId, 60);
      const finalStock = await getInventoryStock(config, sku);
      const timeline = await fetchAdminOrderTimeline(config, order.id);

      return {
        demo: 'payment-timeout-recovery',
        sku,
        orderId: order.id,
        finalStatus: terminal.status,
        initialStock: 10,
        finalStock,
        durationMs: Date.now() - startedAt,
        timeline,
      };
    } finally {
      await setSimGatewayMode(config, 'SUCCESS');
    }
  });
}
