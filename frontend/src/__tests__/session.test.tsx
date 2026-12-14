import { afterEach, describe, expect, it, vi } from 'vitest';
import { GatewayApiClient } from '../api/client';
import { getGatewaySession, isSignedSessionMode, setSignedSessionMode } from '../api/session';

describe('Signed anonymous session frontend integration', () => {
  afterEach(() => {
    setSignedSessionMode(false);
    vi.restoreAllMocks();
  });

  it('sends credentials: same-origin and omits X-User-Id when signed session mode is active', async () => {
    const fetchMock = vi.fn(async () =>
      new Response(
        JSON.stringify({
          userId: 'anon-0123456789abcdef',
          authMode: 'ANONYMOUS_SIGNED_COOKIE',
          editable: false,
          expiresAt: '2026-12-15T00:00:00Z',
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } },
      ),
    );

    const client = new GatewayApiClient({
      baseUrl: '',
      fetchImpl: fetchMock as unknown as typeof fetch,
      getUserId: () => 'dev-should-not-be-sent',
    });

    const session = await getGatewaySession(undefined, client);
    expect(session.authMode).toBe('ANONYMOUS_SIGNED_COOKIE');
    expect(session.editable).toBe(false);
    expect(session.userId).toBe('anon-0123456789abcdef');

    setSignedSessionMode(true);
    expect(isSignedSessionMode()).toBe(true);

    await client.request({
      method: 'GET',
      path: '/api/orders',
      includeUserId: true,
    });

    const [, lastInit] = fetchMock.mock.calls[1] as unknown as [string, RequestInit];
    expect(lastInit.credentials).toBe('same-origin');
    const headers = lastInit.headers as Headers;
    expect(headers.get('X-User-Id')).toBeNull();
  });

  it('retains X-User-Id header in local dev mode when signed session mode is inactive', async () => {
    const fetchMock = vi.fn(async () =>
      new Response(JSON.stringify({ ok: true }), {
        status: 200,
        headers: { 'Content-Type': 'application/json' },
      }),
    );

    setSignedSessionMode(false);
    const client = new GatewayApiClient({
      baseUrl: '',
      fetchImpl: fetchMock as unknown as typeof fetch,
      getUserId: () => 'dev-local-user',
    });

    await client.request({
      method: 'GET',
      path: '/api/orders',
      includeUserId: true,
    });

    const [, init] = fetchMock.mock.calls[0] as unknown as [string, RequestInit];
    expect(init.credentials).toBe('same-origin');
    expect((init.headers as Headers).get('X-User-Id')).toBe('dev-local-user');
  });
});
