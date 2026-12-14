import type { ZodType, ZodTypeDef } from 'zod';
import { getOrCreateDevUserId } from '../lib/identity';
import { resolveRequestId } from '../lib/requestId';
import { ApiError, parseProblemDetail, parseRetryAfterHeader } from './errors';
import { isSignedSessionMode } from './session';

export type HttpMethod = 'GET' | 'POST' | 'PUT' | 'PATCH' | 'DELETE';

export interface ApiClientConfig {
  baseUrl?: string;
  defaultTimeoutMs?: number;
  retryDelayMs?: number;
  fetchImpl?: typeof fetch;
  getUserId?: () => string;
}

export interface ApiRequestOptions<T> {
  method: HttpMethod;
  path: string;
  query?: Record<string, string | number | boolean | undefined | null>;
  body?: unknown;
  schema?: ZodType<T, ZodTypeDef, unknown>;
  includeUserId?: boolean;
  userId?: string;
  idempotencyKey?: string;
  ifNoneMatch?: string;
  requestId?: string;
  timeoutMs?: number;
  signal?: AbortSignal;
}

export interface ApiResult<T> {
  status: number;
  data: T;
  notModified: false;
  etag?: string;
  requestId: string;
}

export interface ApiNotModifiedResult {
  status: 304;
  data: undefined;
  notModified: true;
  etag?: string;
  requestId: string;
}

export type ConditionalApiResult<T> = ApiResult<T> | ApiNotModifiedResult;

const RETRYABLE_GET_STATUSES = new Set([502, 503, 504]);
const DEFAULT_TIMEOUT_MS = 8000;
const DEFAULT_RETRY_DELAY_MS = 150;

function normalizeBaseUrl(raw?: string): string {
  const value = raw ?? import.meta.env?.VITE_API_BASE_URL ?? '';
  return value.trim().replace(/\/+$/, '');
}

function buildUrl(
  baseUrl: string,
  path: string,
  query?: Record<string, string | number | boolean | undefined | null>,
): string {
  const normalizedPath = path.startsWith('/') ? path : `/${path}`;
  const full = `${baseUrl}${normalizedPath}`;
  if (!query) {
    return full;
  }
  const params = new URLSearchParams();
  for (const [key, value] of Object.entries(query)) {
    if (value !== undefined && value !== null && value !== '') {
      params.set(key, String(value));
    }
  }
  const qs = params.toString();
  return qs ? `${full}?${qs}` : full;
}

function sleepWithAbort(ms: number, signal?: AbortSignal): Promise<void> {
  if (ms <= 0) {
    return Promise.resolve();
  }
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(new DOMException('Aborted', 'AbortError'));
      return;
    }
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      reject(new DOMException('Aborted', 'AbortError'));
    };
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

export class GatewayApiClient {
  private readonly baseUrl: string;
  private readonly defaultTimeoutMs: number;
  private readonly retryDelayMs: number;
  private readonly fetchImpl: typeof fetch;
  private readonly getUserId: () => string;

  constructor(config: ApiClientConfig = {}) {
    this.baseUrl = normalizeBaseUrl(config.baseUrl);
    this.defaultTimeoutMs = config.defaultTimeoutMs ?? DEFAULT_TIMEOUT_MS;
    this.retryDelayMs = config.retryDelayMs ?? DEFAULT_RETRY_DELAY_MS;
    this.fetchImpl = config.fetchImpl ?? ((input, init) => globalThis.fetch(input, init));
    this.getUserId = config.getUserId ?? (() => getOrCreateDevUserId());
  }

  async request<T>(options: ApiRequestOptions<T>): Promise<ApiResult<T>> {
    const res = await this.requestConditional(options);
    if (res.notModified) {
      throw new ApiError({
        kind: 'invalid_response',
        status: 304,
        message: 'Unexpected 304 Not Modified response for unconditional request.',
        requestId: res.requestId,
      });
    }
    return res;
  }

  async requestConditional<T>(options: ApiRequestOptions<T>): Promise<ConditionalApiResult<T>> {
    const requestId = resolveRequestId(options.requestId);
    const maxAttempts = options.method === 'GET' ? 2 : 1;

    for (let attempt = 1; attempt <= maxAttempts; attempt++) {
      try {
        return await this.executeAttempt(options, requestId);
      } catch (err) {
        const apiError = err instanceof ApiError ? err : this.wrapUnknownError(err, requestId);
        const canRetry =
          attempt < maxAttempts &&
          options.method === 'GET' &&
          !options.signal?.aborted &&
          (apiError.kind === 'network' ||
            apiError.kind === 'timeout' ||
            (apiError.kind === 'http' &&
              apiError.status !== undefined &&
              RETRYABLE_GET_STATUSES.has(apiError.status)));

        if (!canRetry) {
          throw apiError;
        }
        try {
          await sleepWithAbort(this.retryDelayMs, options.signal);
        } catch {
          throw new ApiError({
            kind: 'aborted',
            message: 'Request was cancelled by caller.',
            requestId,
          });
        }
      }
    }

    throw new ApiError({
      kind: 'network',
      message: 'Request failed after maximum attempts.',
      requestId,
    });
  }

  private async executeAttempt<T>(
    options: ApiRequestOptions<T>,
    requestId: string,
  ): Promise<ConditionalApiResult<T>> {
    const url = buildUrl(this.baseUrl, options.path, options.query);
    const headers = new Headers();
    headers.set('Accept', 'application/json');
    headers.set('X-Request-Id', requestId);

    if (options.includeUserId && !isSignedSessionMode()) {
      headers.set('X-User-Id', options.userId ?? this.getUserId());
    }
    if (options.idempotencyKey) {
      headers.set('Idempotency-Key', options.idempotencyKey);
    }
    if (options.ifNoneMatch) {
      headers.set('If-None-Match', options.ifNoneMatch);
    }
    if (options.body !== undefined) {
      headers.set('Content-Type', 'application/json');
    }

    const timeoutMs = options.timeoutMs ?? this.defaultTimeoutMs;
    const attemptController = new AbortController();
    let timedOut = false;

    const onCallerAbort = () => attemptController.abort();
    if (options.signal) {
      if (options.signal.aborted) {
        throw new ApiError({
          kind: 'aborted',
          message: 'Request was cancelled by caller.',
          requestId,
        });
      }
      options.signal.addEventListener('abort', onCallerAbort, { once: true });
    }

    const timeoutHandle = setTimeout(() => {
      timedOut = true;
      attemptController.abort();
    }, timeoutMs);

    let response: Response;
    try {
      response = await this.fetchImpl(url, {
        method: options.method,
        headers,
        credentials: 'same-origin',
        body: options.body !== undefined ? JSON.stringify(options.body) : undefined,
        signal: attemptController.signal,
      });
    } catch (err) {
      if (timedOut) {
        throw new ApiError({
          kind: 'timeout',
          message: `Request timed out after ${timeoutMs}ms.`,
          requestId,
          cause: err,
        });
      }
      if (options.signal?.aborted) {
        throw new ApiError({
          kind: 'aborted',
          message: 'Request was cancelled by caller.',
          requestId,
          cause: err,
        });
      }
      throw new ApiError({
        kind: 'network',
        message: 'Network error while contacting FlashCart gateway.',
        requestId,
        cause: err,
      });
    } finally {
      clearTimeout(timeoutHandle);
      options.signal?.removeEventListener('abort', onCallerAbort);
    }

    const responseRequestId = response.headers.get('X-Request-Id') || requestId;
    const etag = response.headers.get('ETag') ?? undefined;

    if (response.status === 304) {
      return {
        status: 304,
        data: undefined,
        notModified: true,
        etag,
        requestId: responseRequestId,
      };
    }

    if (!response.ok) {
      const retryAfterSeconds = parseRetryAfterHeader(response.headers.get('Retry-After'));
      let parsedBody: unknown;
      try {
        const text = await response.text();
        parsedBody = text ? JSON.parse(text) : undefined;
      } catch {
        parsedBody = undefined;
      }
      const problem = parseProblemDetail(parsedBody);
      throw new ApiError({
        kind: 'http',
        status: response.status,
        errorCode: problem?.errorCode,
        title: problem?.title,
        detail: problem?.detail,
        message:
          problem?.detail ||
          problem?.title ||
          `HTTP ${response.status} ${response.statusText || 'Error'}`,
        requestId: responseRequestId,
        retryAfterSeconds,
        problem,
      });
    }

    if (response.status === 204) {
      return {
        status: 204,
        data: undefined as T,
        notModified: false,
        etag,
        requestId: responseRequestId,
      };
    }

    let rawJson: unknown;
    try {
      const text = await response.text();
      rawJson = text ? JSON.parse(text) : undefined;
    } catch (err) {
      throw new ApiError({
        kind: 'invalid_response',
        status: response.status,
        message: 'Received malformed JSON response from gateway.',
        requestId: responseRequestId,
        cause: err,
      });
    }

    if (options.schema) {
      const parsed = options.schema.safeParse(rawJson);
      if (!parsed.success) {
        throw new ApiError({
          kind: 'invalid_response',
          status: response.status,
          message: `Response schema validation failed: ${parsed.error.issues[0]?.message ?? 'invalid payload'}`,
          requestId: responseRequestId,
          cause: parsed.error,
        });
      }
      return {
        status: response.status,
        data: parsed.data,
        notModified: false,
        etag,
        requestId: responseRequestId,
      };
    }

    return {
      status: response.status,
      data: rawJson as T,
      notModified: false,
      etag,
      requestId: responseRequestId,
    };
  }

  private wrapUnknownError(err: unknown, requestId: string): ApiError {
    return new ApiError({
      kind: 'network',
      message: err instanceof Error ? err.message : 'Unexpected request error.',
      requestId,
      cause: err,
    });
  }
}

export const apiClient = new GatewayApiClient();
