import { beforeEach, describe, expect, it } from 'vitest';
import {
  clearCheckoutAttempt,
  computeCheckoutPayloadHash,
  createFreshCheckoutAttempt,
  getOrCreateCheckoutAttempt,
  saveCheckoutAttempt,
} from '../lib/checkoutStorage';

function createMemoryStorage(): Storage {
  const map = new Map<string, string>();
  return {
    get length() {
      return map.size;
    },
    clear: () => map.clear(),
    getItem: (k) => map.get(k) ?? null,
    key: (i) => Array.from(map.keys())[i] ?? null,
    removeItem: (k) => map.delete(k),
    setItem: (k, v) => map.set(k, v),
  };
}

const PAYLOAD_A = {
  expectedCurrency: 'USD',
  items: [{ productId: '3bcefa68-ee8b-4a7a-9c67-106f90bc67e4', quantity: 1, expectedUnitPriceCents: 2499 }],
};

const PAYLOAD_B = {
  expectedCurrency: 'USD',
  items: [{ productId: '3bcefa68-ee8b-4a7a-9c67-106f90bc67e4', quantity: 1, expectedUnitPriceCents: 2999 }],
};

describe('checkoutStorage', () => {
  let storage: Storage;

  beforeEach(() => {
    storage = createMemoryStorage();
  });

  it('reuses the exact Idempotency-Key across refreshes when payload is unchanged', () => {
    const first = getOrCreateCheckoutAttempt('u1', PAYLOAD_A, storage);
    const second = getOrCreateCheckoutAttempt('u1', PAYLOAD_A, storage);
    expect(second.idempotencyKey).toBe(first.idempotencyKey);
    expect(second.payloadHash).toBe(computeCheckoutPayloadHash(PAYLOAD_A));
  });

  it('locks an uncertain attempt even if cart payload changes until explicitly cleared', () => {
    const first = getOrCreateCheckoutAttempt('u1', PAYLOAD_A, storage);
    saveCheckoutAttempt('u1', { ...first, state: 'uncertain' }, storage);

    const afterRefresh = getOrCreateCheckoutAttempt('u1', PAYLOAD_B, storage);
    expect(afterRefresh.idempotencyKey).toBe(first.idempotencyKey);
    expect(afterRefresh.state).toBe('uncertain');
    expect(afterRefresh.payload).toEqual(PAYLOAD_A);

    clearCheckoutAttempt('u1', storage);
    const fresh = createFreshCheckoutAttempt('u1', PAYLOAD_B, storage);
    expect(fresh.idempotencyKey).not.toBe(first.idempotencyKey);
    expect(fresh.payload).toEqual(PAYLOAD_B);
  });
});
