export type ApiErrorKind = 'http' | 'network' | 'timeout' | 'aborted' | 'invalid_response';

export interface ProblemDetailPayload {
  type?: string;
  title?: string;
  status?: number;
  detail?: string;
  instance?: string;
  errorCode?: string;
  [key: string]: unknown;
}

export interface ApiErrorOptions {
  kind: ApiErrorKind;
  message: string;
  status?: number;
  errorCode?: string;
  title?: string;
  detail?: string;
  requestId?: string;
  retryAfterSeconds?: number;
  problem?: ProblemDetailPayload;
  cause?: unknown;
}

export class ApiError extends Error {
  readonly kind: ApiErrorKind;
  readonly status?: number;
  readonly errorCode?: string;
  readonly title?: string;
  readonly detail?: string;
  readonly requestId?: string;
  readonly retryAfterSeconds?: number;
  readonly problem?: ProblemDetailPayload;

  constructor(options: ApiErrorOptions) {
    super(options.message, options.cause ? { cause: options.cause } : undefined);
    this.name = 'ApiError';
    this.kind = options.kind;
    this.status = options.status;
    this.errorCode = options.errorCode;
    this.title = options.title;
    this.detail = options.detail;
    this.requestId = options.requestId;
    this.retryAfterSeconds = options.retryAfterSeconds;
    this.problem = options.problem;
  }
}

export function parseRetryAfterHeader(
  headerValue: string | null,
  nowMs: number = Date.now(),
): number | undefined {
  if (!headerValue) {
    return undefined;
  }
  const trimmed = headerValue.trim();
  if (/^\d+$/.test(trimmed)) {
    const seconds = Number.parseInt(trimmed, 10);
    return Number.isFinite(seconds) && seconds >= 0 ? seconds : undefined;
  }
  const parsedDateMs = Date.parse(trimmed);
  if (!Number.isNaN(parsedDateMs)) {
    const deltaSeconds = Math.ceil((parsedDateMs - nowMs) / 1000);
    return Math.max(0, deltaSeconds);
  }
  return undefined;
}

export function parseProblemDetail(raw: unknown): ProblemDetailPayload | undefined {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
    return undefined;
  }
  const record = raw as Record<string, unknown>;
  const hasProblemField =
    typeof record.title === 'string' ||
    typeof record.detail === 'string' ||
    typeof record.errorCode === 'string' ||
    typeof record.status === 'number';
  if (!hasProblemField) {
    return undefined;
  }
  return record as ProblemDetailPayload;
}
