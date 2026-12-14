import type { CreateOrderInput } from '../api/orders';

export type CheckoutAttemptState = 'idle' | 'submitting' | 'uncertain' | 'price_changed';

export interface CheckoutAttempt {
  idempotencyKey: string;
  payloadHash: string;
  payload: CreateOrderInput;
  state: CheckoutAttemptState;
  createdAt: string;
}

function storageKey(userId: string): string {
  return `flashcart.checkoutAttempt.${userId}`;
}

export function computeCheckoutPayloadHash(payload: CreateOrderInput): string {
  const canonicalItems = [...payload.items]
    .sort((a, b) => a.productId.localeCompare(b.productId))
    .map((item) => `${item.productId}:${item.quantity}:${item.expectedUnitPriceCents}`)
    .join('|');
  return `${payload.expectedCurrency}::${canonicalItems}`;
}

function mintKey(): string {
  if (typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function') {
    return crypto.randomUUID();
  }
  return `chk-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;
}

export function loadCheckoutAttempt(
  userId: string,
  storage: Storage = window.sessionStorage,
): CheckoutAttempt | null {
  try {
    const raw = storage.getItem(storageKey(userId));
    if (!raw) return null;
    const parsed = JSON.parse(raw) as Partial<CheckoutAttempt>;
    if (
      typeof parsed.idempotencyKey === 'string' &&
      typeof parsed.payloadHash === 'string' &&
      parsed.payload &&
      Array.isArray(parsed.payload.items) &&
      typeof parsed.state === 'string'
    ) {
      return parsed as CheckoutAttempt;
    }
    return null;
  } catch {
    return null;
  }
}

export function saveCheckoutAttempt(
  userId: string,
  attempt: CheckoutAttempt,
  storage: Storage = window.sessionStorage,
): void {
  try {
    storage.setItem(storageKey(userId), JSON.stringify(attempt));
  } catch {
    // Ignore storage quota errors in private mode
  }
}

export function clearCheckoutAttempt(
  userId: string,
  storage: Storage = window.sessionStorage,
): void {
  try {
    storage.removeItem(storageKey(userId));
  } catch {
    // Ignore storage errors
  }
}

/**
 * Returns the active persisted checkout attempt if one exists and is either:
 *  - unresolved (`uncertain` / `submitting` — MUST reuse exact key & immutable payload), OR
 *  - matches the current cart payload hash (`idle` / `price_changed` with same payload).
 * Only creates a new attempt with a fresh Idempotency-Key when there is no unresolved attempt
 * and the payload changed (or no attempt existed yet).
 */
export function getOrCreateCheckoutAttempt(
  userId: string,
  payload: CreateOrderInput,
  storage: Storage = window.sessionStorage,
): CheckoutAttempt {
  const existing = loadCheckoutAttempt(userId, storage);
  const nextHash = computeCheckoutPayloadHash(payload);

  if (existing) {
    if (existing.state === 'uncertain' || existing.state === 'submitting') {
      return existing;
    }
    if (existing.payloadHash === nextHash) {
      return existing;
    }
  }

  const created: CheckoutAttempt = {
    idempotencyKey: mintKey(),
    payloadHash: nextHash,
    payload,
    state: 'idle',
    createdAt: new Date().toISOString(),
  };
  saveCheckoutAttempt(userId, created, storage);
  return created;
}

export function createFreshCheckoutAttempt(
  userId: string,
  payload: CreateOrderInput,
  storage: Storage = window.sessionStorage,
): CheckoutAttempt {
  const created: CheckoutAttempt = {
    idempotencyKey: mintKey(),
    payloadHash: computeCheckoutPayloadHash(payload),
    payload,
    state: 'idle',
    createdAt: new Date().toISOString(),
  };
  saveCheckoutAttempt(userId, created, storage);
  return created;
}
