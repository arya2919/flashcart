const REQUEST_ID_PATTERN = /^[A-Za-z0-9._-]{8,128}$/;

export function isValidRequestId(value: string): boolean {
  return REQUEST_ID_PATTERN.test(value.trim());
}

export function resolveRequestId(candidate?: string): string {
  if (candidate && isValidRequestId(candidate)) {
    return candidate.trim();
  }
  if (typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function') {
    return crypto.randomUUID();
  }
  return `req-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;
}
