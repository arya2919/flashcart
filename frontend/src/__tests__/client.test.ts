import { describe, expect, it, vi } from 'vitest';
import { GatewayApiClient } from '../api/client';
import { getProduct, searchProducts } from '../api/catalog';
import { ApiError, parseRetryAfterHeader } from '../api/errors';
import { createOrder, getOrderStatus } from '../api/orders';

const SAMPLE_UUID = '3bcefa68-ee8b-4a7a-9c67-106f90bc67e4';
const SAMPLE_ORDER_UUID = '91705079-8841-4089-a329-23a214a3a8d6';

function jsonResponse(
  body: unknown,
  status = 200,
  extraHeaders: Record<string, string> = {},
): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: {
      'Content-Type': status >= 400 ? 'application/problem+json' : 'application/json',
      ...extraHeaders,
    },
  });
}

describe('GatewayApiClient', () => {
  it('validates 200 success responses and attaches X-Request-Id', async () => {
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(
      jsonResponse(
        {
          id: SAMPLE_UUID,
          sku: 'K8S-DEMO-001',
          name: 'Demo Headphones',
          description: 'Wireless',
          priceCents: 2499,
          currency: 'USD',
          categoryId: SAMPLE_UUID,
          status: 'ACTIVE',
          version: 1,
        },
        200,
        { 'X-Request-Id': 'req-echoed-1234' },
      ),
    );

    const client = new GatewayApiClient({
      baseUrl: 'http://localhost:8080',
      retryDelayMs: 0,
      fetchImpl: fetchMock,
      getUserId: () => 'dev-user-test',
    });

    const product = await getProduct(SAMPLE_UUID, undefined, client);
    expect(product.sku).toBe('K8S-DEMO-001');
    expect(product.priceCents).toBe(2499);
    expect(fetchMock).toHaveBeenCalledTimes(1);

    const [url, init] = fetchMock.mock.calls[0]!;
    expect(url).toBe(`http://localhost:8080/api/catalog/products/${SAMPLE_UUID}`);
    const headers = init?.headers as Headers;
    expect(headers.get('X-Request-Id')).toBeTruthy();
  });

  it('handles HTTP 202 Accepted and 200 idempotent replay on createOrder', async () => {
    const orderPayload = {
      id: SAMPLE_ORDER_UUID,
      userId: 'dev-user-test',
      status: 'PENDING',
      totalCents: 2499,
      currency: 'USD',
      createdAt: '2026-12-14T05:00:00Z',
      updatedAt: '2026-12-14T05:00:00Z',
      items: [
        {
          productId: SAMPLE_UUID,
          sku: 'K8S-DEMO-001',
          nameSnapshot: 'Demo Headphones',
          unitPriceCents: 2499,
          quantity: 1,
        },
      ],
    };

    const fetchMock = vi
      .fn<typeof fetch>()
      .mockResolvedValueOnce(jsonResponse(orderPayload, 202))
      .mockResolvedValueOnce(jsonResponse(orderPayload, 200));

    const client = new GatewayApiClient({
      retryDelayMs: 0,
      fetchImpl: fetchMock,
      getUserId: () => 'dev-user-test',
    });

    const first = await createOrder(
      {
        expectedCurrency: 'USD',
        items: [{ productId: SAMPLE_UUID, quantity: 1, expectedUnitPriceCents: 2499 }],
      },
      'idem-order-1',
      client,
    );
    expect(first.status).toBe(202);
    expect(first.replayed).toBe(false);
    expect(first.order.id).toBe(SAMPLE_ORDER_UUID);

    const replay = await createOrder(
      {
        expectedCurrency: 'USD',
        items: [{ productId: SAMPLE_UUID, quantity: 1, expectedUnitPriceCents: 2499 }],
      },
      'idem-order-1',
      client,
    );
    expect(replay.status).toBe(200);
    expect(replay.replayed).toBe(true);

    const firstHeaders = fetchMock.mock.calls[0]![1]?.headers as Headers;
    expect(firstHeaders.get('X-User-Id')).toBe('dev-user-test');
    expect(firstHeaders.get('Idempotency-Key')).toBe('idem-order-1');
  });

  it('handles HTTP 304 Not Modified with If-None-Match and ETag without parsing JSON', async () => {
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(
      new Response(null, {
        status: 304,
        headers: { ETag: '"abc123"', 'X-Request-Id': 'req-304-test' },
      }),
    );

    const client = new GatewayApiClient({
      retryDelayMs: 0,
      fetchImpl: fetchMock,
      getUserId: () => 'dev-user-test',
    });

    const result = await getOrderStatus(SAMPLE_ORDER_UUID, '"abc123"', undefined, client);
    expect(result.status).toBe(304);
    expect(result.notModified).toBe(true);
    expect(result.etag).toBe('"abc123"');
    expect(result.data).toBeUndefined();

    const headers = fetchMock.mock.calls[0]![1]?.headers as Headers;
    expect(headers.get('If-None-Match')).toBe('"abc123"');
  });

  it('parses 404 and 409 ProblemDetail responses without retrying', async () => {
    const fetchMock = vi
      .fn<typeof fetch>()
      .mockResolvedValueOnce(
        jsonResponse(
          {
            type: 'https://flashcart.local/errors/not-found',
            title: 'Not Found',
            status: 404,
            detail: 'Product not found',
            errorCode: 'PRODUCT_NOT_FOUND',
          },
          404,
          { 'X-Request-Id': 'req-404-0001' },
        ),
      )
      .mockResolvedValueOnce(
        jsonResponse(
          {
            type: 'https://flashcart.local/errors/price-mismatch',
            title: 'Conflict',
            status: 409,
            detail: 'Price changed from 2499 to 2999',
            errorCode: 'PRICE_MISMATCH',
          },
          409,
          { 'X-Request-Id': 'req-409-0001' },
        ),
      );

    const client = new GatewayApiClient({
      retryDelayMs: 0,
      fetchImpl: fetchMock,
      getUserId: () => 'dev-user-test',
    });

    await expect(getProduct(SAMPLE_UUID, undefined, client)).rejects.toMatchObject({
      name: 'ApiError',
      kind: 'http',
      status: 404,
      errorCode: 'PRODUCT_NOT_FOUND',
      detail: 'Product not found',
      requestId: 'req-404-0001',
    });

    await expect(
      createOrder(
        {
          expectedCurrency: 'USD',
          items: [{ productId: SAMPLE_UUID, quantity: 1, expectedUnitPriceCents: 2499 }],
        },
        'idem-409',
        client,
      ),
    ).rejects.toMatchObject({
      name: 'ApiError',
      kind: 'http',
      status: 409,
      errorCode: 'PRICE_MISMATCH',
    });

    expect(fetchMock).toHaveBeenCalledTimes(2);
  });

  it('parses 429 Retry-After header (seconds and HTTP-date) and never auto-retries', async () => {
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(
      jsonResponse(
        {
          title: 'Too Many Requests',
          status: 429,
          detail: 'Rate limit exceeded',
          errorCode: 'RATE_LIMITED',
        },
        429,
        { 'Retry-After': '7' },
      ),
    );

    const client = new GatewayApiClient({
      retryDelayMs: 0,
      fetchImpl: fetchMock,
      getUserId: () => 'dev-user-test',
    });

    await expect(searchProducts({ q: 'headphones' }, undefined, client)).rejects.toMatchObject({
      kind: 'http',
      status: 429,
      errorCode: 'RATE_LIMITED',
      retryAfterSeconds: 7,
    });
    expect(fetchMock).toHaveBeenCalledTimes(1);

    const now = Date.UTC(2026, 11, 14, 12, 0, 0);
    const futureHeader = new Date(now + 12_000).toUTCString();
    expect(parseRetryAfterHeader(futureHeader, now)).toBe(12);
  });

  it('retries eligible GET 503 at most once and never retries POST 503', async () => {
    const getFetch = vi
      .fn<typeof fetch>()
      .mockResolvedValueOnce(jsonResponse({ title: 'Service Unavailable', status: 503 }, 503))
      .mockResolvedValueOnce(
        jsonResponse(
          {
            items: [],
            page: 0,
            size: 20,
            totalElements: 0,
            totalPages: 0,
            hasNext: false,
            hasPrevious: false,
          },
          200,
        ),
      );

    const getClient = new GatewayApiClient({
      retryDelayMs: 0,
      fetchImpl: getFetch,
      getUserId: () => 'dev-user-test',
    });

    const recovered = await searchProducts({ q: 'laptop' }, undefined, getClient);
    expect(recovered.items).toEqual([]);
    expect(getFetch).toHaveBeenCalledTimes(2);

    // Exhausts after 2 total attempts on persistent 503
    const persistent503 = vi
      .fn<typeof fetch>()
      .mockResolvedValue(jsonResponse({ title: 'Service Unavailable', status: 503 }, 503));
    const failingGetClient = new GatewayApiClient({
      retryDelayMs: 0,
      fetchImpl: persistent503,
      getUserId: () => 'dev-user-test',
    });
    await expect(searchProducts({ q: 'laptop' }, undefined, failingGetClient)).rejects.toMatchObject(
      { kind: 'http', status: 503 },
    );
    expect(persistent503).toHaveBeenCalledTimes(2);

    // POST must NEVER be retried
    const postFetch = vi
      .fn<typeof fetch>()
      .mockResolvedValue(jsonResponse({ title: 'Service Unavailable', status: 503 }, 503));
    const postClient = new GatewayApiClient({
      retryDelayMs: 0,
      fetchImpl: postFetch,
      getUserId: () => 'dev-user-test',
    });
    await expect(
      createOrder(
        {
          expectedCurrency: 'USD',
          items: [{ productId: SAMPLE_UUID, quantity: 1, expectedUnitPriceCents: 2499 }],
        },
        'idem-post-503',
        postClient,
      ),
    ).rejects.toMatchObject({ kind: 'http', status: 503 });
    expect(postFetch).toHaveBeenCalledTimes(1);
  });

  it('aborts on timeout and supports caller AbortSignal cancellation without retrying', async () => {
    const slowFetch = vi.fn<typeof fetch>().mockImplementation(
      (_url, init) =>
        new Promise((_resolve, reject) => {
          init?.signal?.addEventListener('abort', () => {
            reject(new DOMException('Aborted', 'AbortError'));
          });
        }),
    );

    const timeoutClient = new GatewayApiClient({
      defaultTimeoutMs: 25,
      retryDelayMs: 0,
      fetchImpl: slowFetch,
      getUserId: () => 'dev-user-test',
    });

    // POST timeout -> fails after 1 attempt with kind: 'timeout'
    await expect(
      timeoutClient.request({ method: 'POST', path: '/api/orders', body: {} }),
    ).rejects.toMatchObject({ kind: 'timeout' });
    expect(slowFetch).toHaveBeenCalledTimes(1);

    // Caller abort -> fails immediately with kind: 'aborted' and 0 retries
    const callerAbort = new AbortController();
    callerAbort.abort();
    await expect(
      timeoutClient.request({ method: 'GET', path: '/api/search', signal: callerAbort.signal }),
    ).rejects.toMatchObject({ kind: 'aborted' });
  });

  it('throws invalid_response ApiError on malformed JSON or Zod schema mismatch', async () => {
    const malformedFetch = vi
      .fn<typeof fetch>()
      .mockResolvedValueOnce(new Response('not-valid-json', { status: 200 }))
      .mockResolvedValueOnce(jsonResponse({ unexpected: 'shape' }, 200));

    const client = new GatewayApiClient({
      retryDelayMs: 0,
      fetchImpl: malformedFetch,
      getUserId: () => 'dev-user-test',
    });

    await expect(getProduct(SAMPLE_UUID, undefined, client)).rejects.toBeInstanceOf(ApiError);
    await expect(getProduct(SAMPLE_UUID, undefined, client)).rejects.toMatchObject({
      kind: 'invalid_response',
      status: 200,
    });
  });
});
