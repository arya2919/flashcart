import { describe, expect, it, vi } from 'vitest';
import { startOrderEventStream, type OrderStreamEvent } from '../api/orderStream';

const ORDER_ID = '91705079-8841-4089-a329-23a214a3a8d6';

function createSseResponse(chunks: string[], status = 200): Response {
  const encoder = new TextEncoder();
  const stream = new ReadableStream<Uint8Array>({
    start(controller) {
      for (const chunk of chunks) {
        controller.enqueue(encoder.encode(chunk));
      }
      controller.close();
    },
  });
  return new Response(stream, {
    status,
    headers: { 'Content-Type': 'text/event-stream' },
  });
}

describe('startOrderEventStream', () => {
  it('sends X-User-Id and Last-Event-ID on reconnect, deduplicates events, and stops on terminal', async () => {
    const firstStream = createSseResponse([
      ':keepalive\n\n',
      `id:1\nevent:order-status\ndata:${JSON.stringify({
        orderId: ORDER_ID,
        eventSeq: 1,
        status: 'Placed',
        message: 'Placed',
        timestamp: '2026-12-14T05:00:00Z',
      })}\n\n`,
    ]);

    const secondStream = createSseResponse([
      // Duplicate seq=1 (must be ignored)
      `id:1\nevent:order-status\ndata:${JSON.stringify({
        orderId: ORDER_ID,
        eventSeq: 1,
        status: 'Placed',
        message: 'Placed',
        timestamp: '2026-12-14T05:00:00Z',
      })}\n\n`,
      // Terminal seq=5
      `id:5\nevent:order-status\ndata:${JSON.stringify({
        orderId: ORDER_ID,
        eventSeq: 5,
        status: 'Confirmed',
        message: 'Confirmed',
        timestamp: '2026-12-14T05:00:05Z',
      })}\n\n`,
    ]);

    const fetchMock = vi
      .fn<typeof fetch>()
      .mockResolvedValueOnce(firstStream)
      .mockResolvedValueOnce(secondStream);

    const received: OrderStreamEvent[] = [];
    const onFallback = vi.fn();

    await new Promise<void>((resolve) => {
      startOrderEventStream({
        orderId: ORDER_ID,
        userId: 'dev-sse-user',
        backoffScheduleMs: [0],
        maxReconnectAttempts: 2,
        fetchImpl: fetchMock,
        onEvent: (ev) => {
          received.push(ev);
          if (ev.status === 'Confirmed') {
            resolve();
          }
        },
        onFallbackToPolling: onFallback,
      });
    });

    expect(received.map((e) => [e.eventSeq, e.status])).toEqual([
      [1, 'Placed'],
      [5, 'Confirmed'],
    ]);
    expect(onFallback).not.toHaveBeenCalled();
    expect(fetchMock).toHaveBeenCalledTimes(2);

    const firstHeaders = fetchMock.mock.calls[0]![1]?.headers as Headers;
    expect(firstHeaders.get('X-User-Id')).toBe('dev-sse-user');
    expect(firstHeaders.get('Last-Event-ID')).toBeNull();

    const secondHeaders = fetchMock.mock.calls[1]![1]?.headers as Headers;
    expect(secondHeaders.get('X-User-Id')).toBe('dev-sse-user');
    expect(secondHeaders.get('Last-Event-ID')).toBe('1');
  });

  it('falls back to ETag polling after bounded reconnect attempts fail', async () => {
    const fetchMock = vi
      .fn<typeof fetch>()
      .mockResolvedValue(new Response('unavailable', { status: 503 }));

    const fallbackReason = await new Promise<string>((resolve) => {
      startOrderEventStream({
        orderId: ORDER_ID,
        userId: 'dev-sse-user',
        backoffScheduleMs: [0, 0],
        maxReconnectAttempts: 2,
        fetchImpl: fetchMock,
        onEvent: () => {},
        onFallbackToPolling: resolve,
      });
    });

    expect(fallbackReason).toContain('503');
    expect(fetchMock).toHaveBeenCalledTimes(3); // initial + 2 retries
  });
});
