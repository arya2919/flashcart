const STORAGE_KEY = 'flashcart.devUserId';
const USER_ID_PATTERN = /^[A-Za-z0-9._-]{3,64}$/;

function generateDevUserId(): string {
  const randomPart =
    typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function'
      ? crypto.randomUUID().slice(0, 8)
      : Math.random().toString(36).slice(2, 10);
  return `dev-user-${randomPart}`;
}

export function isValidUserId(value: string): boolean {
  return USER_ID_PATTERN.test(value.trim());
}

export function getOrCreateDevUserId(storage: Storage = window.localStorage): string {
  try {
    const existing = storage.getItem(STORAGE_KEY);
    if (existing && isValidUserId(existing)) {
      return existing;
    }
    const created = generateDevUserId();
    storage.setItem(STORAGE_KEY, created);
    return created;
  } catch {
    return generateDevUserId();
  }
}

export function setDevUserId(nextUserId: string, storage: Storage = window.localStorage): string {
  const trimmed = nextUserId.trim();
  if (!isValidUserId(trimmed)) {
    throw new Error('User ID must be 3-64 characters using letters, numbers, ".", "_" or "-".');
  }
  storage.setItem(STORAGE_KEY, trimmed);
  return trimmed;
}

export function resetDevUserId(storage: Storage = window.localStorage): string {
  const created = generateDevUserId();
  storage.setItem(STORAGE_KEY, created);
  return created;
}
