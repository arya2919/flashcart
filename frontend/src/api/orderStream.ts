import { z } from 'zod';
import { PublicOrderStatusSchema, type PublicOrderStatus } from './schemas';
import { isSignedSessionMode } from './session';

export const OrderStreamEventSchema = z.object({
  orderId: z.string().uuid(),
  eventSeq: z.number().int().nonnegative(),
  status: PublicOrderStatusSchema,
  message: z.string(),
  timestamp: z.string(),
});
export type OrderStreamEvent = z.infer<typeof OrderStreamEventSchema>;

export type StreamConnectionState = 'connecting' | 'live' | 'reconnecting' | 'polling' | 'closed';

export interface OrderStreamOptions {
  orderId: string;
  userId: string;
  baseUrl?: string;
  initialLastEventId?: number;
  maxReconnectAttempts?: number;
  backoffScheduleMs?: number[];
  fetchImpl?: typeof fetch;
  onEvent: (event: OrderStreamEvent) => void;
  onStateChange?: (state: StreamConnectionState) => void;
  onFallbackToPolling: (reason: string) => void;
}

export function isTerminalPublicStatus(status: PublicOrderStatus): boolean {
  return status === 'Confirmed' || status === 'Cancelled';
}

function sleepWithAbort(ms: number, signal: AbortSignal): Promise<void> {
  if (ms <= 0) return Promise.resolve();
  return new Promise((resolve, reject) => {
    if (signal.aborted) {
      reject(new DOMException('Aborted', 'AbortError'));
      return;
    }
    const timer = setTimeout(() => {
      signal.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      reject(new DOMException('Aborted', 'AbortError'));
    };
    signal.addEventListener('abort', onAbort, { once: true });
  });
}

/**
 * Header-compatible fetch() SSE client supporting X-User-Id and monotonic Last-Event-ID.
 * Deduplicates frames by eventSeq, ignores :keepalive comments, reconnects with bounded
 * exponential backoff, and falls back cleanly to ETag polling if streaming fails.
 */
export function startOrderEventStream(options: OrderStreamOptions): { stop: () => void } {
  const controller = new AbortController();
  const fetchImpl = options.fetchImpl ?? ((input, init) => globalThis.fetch(input, init));
  const baseUrl = (options.baseUrl ?? import.meta.env?.VITE_API_BASE_URL ?? '').replace(/\/+$/, '');
  const backoff = options.backoffScheduleMs ?? [1000, 2000, 4000, 8000];
  const maxReconnects = options.maxReconnectAttempts ?? backoff.length;

  let highestSeq = options.initialLastEventId ?? 0;
  let stopped = false;

  const stop = () => {
    if (!stopped) {
      stopped = true;
      controller.abort();
      options.onStateChange?.('closed');
    }
  };

  const processFrame = (rawFrame: string): boolean => {
    const lines = rawFrame.split(/\r?\n/);
    let eventId: string | undefined;
    const dataLines: string[] = [];

    for (const line of lines) {
      if (!line || line.startsWith(':')) {
        // Ignore empty lines and SSE heartbeat comments (:keepalive)
        continue;
      }
      if (line.startsWith('id:')) {
        eventId = line.slice(3).trim();
      } else if (line.startsWith('data:')) {
        dataLines.push(line.slice(5).trimStart());
      }
    }

    if (dataLines.length === 0) {
      return false;
    }

    let parsedJson: unknown;
    try {
      parsedJson = JSON.parse(dataLines.join('\n'));
    } catch {
      return false;
    }

    const parsed = OrderStreamEventSchema.safeParse(parsedJson);
    if (!parsed.success) {
      return false;
    }

    const ev = parsed.data;
    const numericId = eventId && /^\d+$/.test(eventId) ? Number.parseInt(eventId, 10) : ev.eventSeq;
    const effectiveSeq = Math.max(ev.eventSeq, numericId);

    // Strictly deduplicate replayed/duplicate frames
    if (effectiveSeq <= highestSeq) {
      return isTerminalPublicStatus(ev.status);
    }

    highestSeq = effectiveSeq;
    options.onEvent({ ...ev, eventSeq: effectiveSeq });

    if (isTerminalPublicStatus(ev.status)) {
      stop();
      return true;
    }
    return false;
  };

  const run = async () => {
    let reconnectAttempt = 0;

    while (!stopped && !controller.signal.aborted) {
      options.onStateChange?.(reconnectAttempt === 0 ? 'connecting' : 'reconnecting');

      const headers = new Headers();
      headers.set('Accept', 'text/event-stream');
      if (!isSignedSessionMode() && options.userId) {
        headers.set('X-User-Id', options.userId);
      }
      if (highestSeq > 0) {
        headers.set('Last-Event-ID', String(highestSeq));
      }

      try {
        const url = `${baseUrl}/api/orders/${encodeURIComponent(options.orderId)}/events`;
        const response = await fetchImpl(url, {
          method: 'GET',
          headers,
          credentials: 'same-origin',
          signal: controller.signal,
        });

        if (!response.ok || !response.body) {
          // 404/403/401/429/5xx -> fail fast to polling fallback on client errors or after retries
          if (response.status >= 400 && response.status < 500 && response.status !== 429) {
            options.onStateChange?.('polling');
            options.onFallbackToPolling(`SSE rejected with HTTP ${response.status}`);
            return;
          }
          throw new Error(`SSE HTTP ${response.status}`);
        }

        options.onStateChange?.('live');
        reconnectAttempt = 0;

        const reader = response.body.getReader();
        const decoder = new TextDecoder();
        let buffer = '';

        while (!stopped && !controller.signal.aborted) {
          const { done, value } = await reader.read();
          if (done) {
            break;
          }
          buffer += decoder.decode(value, { stream: true });
          const frames = buffer.split(/\r?\n\r?\n/);
          buffer = frames.pop() ?? '';

          for (const frame of frames) {
            const reachedTerminal = processFrame(frame);
            if (reachedTerminal) {
              try {
                await reader.cancel();
              } catch {
                // Ignore cancel errors
              }
              return;
            }
          }
        }

        if (buffer.trim()) {
          const reachedTerminal = processFrame(buffer);
          if (reachedTerminal) {
            return;
          }
        }

        // Stream closed cleanly before terminal status (e.g., 5m timeout or pod restart)
        throw new Error('SSE stream ended before terminal order status');
      } catch (err) {
        if (stopped || controller.signal.aborted) {
          return;
        }
        reconnectAttempt += 1;
        if (reconnectAttempt > maxReconnects) {
          options.onStateChange?.('polling');
          options.onFallbackToPolling(
            err instanceof Error ? err.message : 'SSE connection unavailable',
          );
          return;
        }
        const delayMs = backoff[Math.min(reconnectAttempt - 1, backoff.length - 1)] ?? 2000;
        options.onStateChange?.('reconnecting');
        try {
          await sleepWithAbort(delayMs, controller.signal);
        } catch {
          return;
        }
      }
    }
  };

  void run();
  return { stop };
}
