import { beforeEach, describe, expect, it } from 'vitest';
import {
  getOrCreateDevUserId,
  isValidUserId,
  resetDevUserId,
  setDevUserId,
} from '../lib/identity';
import { isValidRequestId, resolveRequestId } from '../lib/requestId';

function createMemoryStorage(): Storage {
  const store = new Map<string, string>();
  return {
    get length() {
      return store.size;
    },
    clear() {
      store.clear();
    },
    getItem(key: string) {
      return store.get(key) ?? null;
    },
    key(index: number) {
      return Array.from(store.keys())[index] ?? null;
    },
    removeItem(key: string) {
      store.delete(key);
    },
    setItem(key: string, value: string) {
      store.set(key, value);
    },
  };
}

describe('Dev Identity & Request ID utilities', () => {
  let storage: Storage;

  beforeEach(() => {
    storage = createMemoryStorage();
  });

  it('generates and persists a stable dev X-User-Id across calls', () => {
    const first = getOrCreateDevUserId(storage);
    const second = getOrCreateDevUserId(storage);
    expect(first).toBe(second);
    expect(first).toMatch(/^dev-user-[a-z0-9-]+$/i);
    expect(isValidUserId(first)).toBe(true);
  });

  it('validates and updates dev X-User-Id and supports reset', () => {
    const updated = setDevUserId('buyer-demo-42', storage);
    expect(updated).toBe('buyer-demo-42');
    expect(getOrCreateDevUserId(storage)).toBe('buyer-demo-42');
    expect(() => setDevUserId('x', storage)).toThrow();
    expect(() => setDevUserId('invalid user id!', storage)).toThrow();

    const reset = resetDevUserId(storage);
    expect(reset).not.toBe('buyer-demo-42');
    expect(getOrCreateDevUserId(storage)).toBe(reset);
  });

  it('preserves valid X-Request-Id and replaces invalid candidates with a generated UUID', () => {
    expect(resolveRequestId('custom-req-123456')).toBe('custom-req-123456');
    const generated = resolveRequestId('bad id!');
    expect(generated).not.toBe('bad id!');
    expect(isValidRequestId(generated)).toBe(true);
  });
});
