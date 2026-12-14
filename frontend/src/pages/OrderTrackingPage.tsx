import { useEffect, useRef, useState } from 'react';
import { Link, useParams } from 'react-router-dom';
import {
  isTerminalPublicStatus,
  startOrderEventStream,
  type OrderStreamEvent,
  type StreamConnectionState,
} from '../api/orderStream';
import { getOrder, getOrderStatus } from '../api/orders';
import type { OrderResponse, OrderStatusResponse, PublicOrderStatus } from '../api/schemas';
import { ErrorBanner } from '../components/ErrorBanner';
import { formatMinorUnits } from '../lib/money';
import styles from './OrderTrackingPage.module.css';

interface StatusHistoryEntry {
  status: PublicOrderStatus;
  occurredAt: string;
}

interface OrderTrackingPageProps {
  userId: string;
  pollIntervalMs?: number;
}

function formatTimestamp(iso: string): string {
  try {
    return new Date(iso).toLocaleString();
  } catch {
    return iso;
  }
}

export function OrderTrackingPage({ userId, pollIntervalMs = 2500 }: OrderTrackingPageProps) {
  const { id: orderId = '' } = useParams();

  const [statusData, setStatusData] = useState<OrderStatusResponse | null>(null);
  const [orderDetails, setOrderDetails] = useState<OrderResponse | null>(null);
  const [loadError, setLoadError] = useState<unknown>(null);
  const [isLoading, setIsLoading] = useState(true);
  const [connState, setConnState] = useState<StreamConnectionState>('connecting');
  const [delayedNotice, setDelayedNotice] = useState<string | null>(null);

  const etagRef = useRef<string | undefined>(undefined);
  const pollTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const pollAbortRef = useRef<AbortController | null>(null);

  useEffect(() => {
    if (!orderId) return;

    let cancelled = false;
    let streamHandle: { stop: () => void } | null = null;
    const initAbort = new AbortController();

    const stopPolling = () => {
      if (pollTimerRef.current) {
        clearTimeout(pollTimerRef.current);
        pollTimerRef.current = null;
      }
      pollAbortRef.current?.abort();
      pollAbortRef.current = null;
    };

    const scheduleNextPoll = () => {
      if (cancelled) return;
      pollTimerRef.current = setTimeout(() => {
        void runSinglePoll();
      }, pollIntervalMs);
    };

    // Sequential ETag polling: never overlaps requests (next poll scheduled only in finally).
    const runSinglePoll = async () => {
      if (cancelled) return;
      pollAbortRef.current = new AbortController();
      try {
        const res = await getOrderStatus(orderId, etagRef.current, pollAbortRef.current.signal);
        if (cancelled) return;
        if (res.etag) {
          etagRef.current = res.etag;
        }
        if (!res.notModified) {
          setStatusData(res.data);
          setDelayedNotice(null);
          if (isTerminalPublicStatus(res.data.status)) {
            setConnState('closed');
            return;
          }
        }
      } catch {
        if (cancelled) return;
        // Transient outage during polling: NEVER show false payment failure
        setDelayedNotice(
          'Status updates are temporarily delayed while backend services recover. Your order is still being tracked.',
        );
      }
      if (!cancelled) {
        scheduleNextPoll();
      }
    };

    const startPollingFallback = (reason: string) => {
      if (cancelled) return;
      setConnState('polling');
      setDelayedNotice(
        `Live stream temporarily unavailable (${reason}). Automatically polling for updates — processing may be delayed.`,
      );
      void runSinglePoll();
    };

    const applyStreamEvent = (ev: OrderStreamEvent) => {
      setDelayedNotice(null);
      setStatusData((prev) => {
        const prevHistory: StatusHistoryEntry[] = prev?.history ?? [];
        const last = prevHistory[prevHistory.length - 1];
        const nextHistory =
          last && last.status === ev.status && last.occurredAt === ev.timestamp
            ? prevHistory
            : [...prevHistory, { status: ev.status, occurredAt: ev.timestamp }];
        return {
          orderId: ev.orderId,
          status: ev.status,
          message: ev.message,
          updatedAt: ev.timestamp,
          history: nextHistory,
        };
      });
    };

    const bootstrap = async () => {
      setIsLoading(true);
      setLoadError(null);
      try {
        const [statusRes, detailRes] = await Promise.all([
          getOrderStatus(orderId, undefined, initAbort.signal),
          getOrder(orderId, initAbort.signal).catch(() => null),
        ]);
        if (cancelled) return;

        if (!statusRes.notModified) {
          etagRef.current = statusRes.etag;
          setStatusData(statusRes.data);
        }
        if (detailRes) {
          setOrderDetails(detailRes);
        }
        setIsLoading(false);

        if (!statusRes.notModified && isTerminalPublicStatus(statusRes.data.status)) {
          setConnState('closed');
          return;
        }

        // Open header-compatible fetch SSE stream
        streamHandle = startOrderEventStream({
          orderId,
          userId,
          onEvent: applyStreamEvent,
          onStateChange: (next) => {
            if (!cancelled) {
              setConnState(next);
              if (next === 'reconnecting') {
                setDelayedNotice(
                  'Live connection interrupted — reconnecting to resume order updates...',
                );
              }
            }
          },
          onFallbackToPolling: startPollingFallback,
        });
      } catch (err) {
        if (!cancelled) {
          setLoadError(err);
          setIsLoading(false);
        }
      }
    };

    void bootstrap();

    return () => {
      cancelled = true;
      initAbort.abort();
      streamHandle?.stop();
      stopPolling();
    };
  }, [orderId, userId, pollIntervalMs]);

  if (isLoading) {
    return (
      <section role="status">
        <h1>Order Tracking</h1>
        <p>Loading order status...</p>
      </section>
    );
  }

  if (loadError) {
    return (
      <section>
        <h1>Order Tracking</h1>
        <ErrorBanner error={loadError} title="Could not load order status" />
        <Link to="/orders">&larr; View My Orders</Link>
      </section>
    );
  }

  if (!statusData) {
    return null;
  }

  const current = statusData.status;
  const terminal = isTerminalPublicStatus(current);

  const stepClass = (step: 'Placed' | 'Processing' | 'Final') => {
    if (step === 'Placed') {
      return current === 'Placed' ? styles.stepActive : styles.stepDone;
    }
    if (step === 'Processing') {
      if (current === 'Processing') return styles.stepActive;
      if (current === 'Confirmed' || current === 'Cancelled') return styles.stepDone;
      return '';
    }
    if (current === 'Confirmed') return styles.stepDone;
    if (current === 'Cancelled') return styles.stepCancelled;
    return '';
  };

  return (
    <section aria-labelledby="tracking-heading">
      <div className={styles.headerRow}>
        <div>
          <h1 id="tracking-heading" style={{ margin: 0 }}>
            Order Status
          </h1>
          <span className={styles.meta}>
            Order ID: <code>{statusData.orderId}</code>
          </span>
        </div>

        <span
          className={`${styles.connBadge} ${
            connState === 'live'
              ? styles.connLive
              : connState === 'polling' || connState === 'reconnecting'
                ? styles.connPolling
                : ''
          }`}
          data-testid="connection-mode"
        >
          {terminal
            ? 'Finalized'
            : connState === 'live'
              ? 'Live (SSE)'
              : connState === 'reconnecting'
                ? 'Reconnecting...'
                : connState === 'polling'
                  ? 'Polling (ETag)'
                  : 'Connecting...'}
        </span>
      </div>

      {delayedNotice && !terminal && (
        <div className={styles.delayBanner} role="status" aria-live="polite">
          {delayedNotice}
        </div>
      )}

      <div className={styles.card} aria-live="polite">
        <h2 style={{ marginTop: 0 }} data-testid="order-public-status">
          {current}
        </h2>
        <p style={{ margin: '0.25rem 0 0.75rem' }}>{statusData.message}</p>

        <ol className={styles.stepper} aria-label="Order progress">
          <li className={`${styles.step} ${stepClass('Placed')}`}>1. Placed</li>
          <li className={`${styles.step} ${stepClass('Processing')}`}>2. Processing</li>
          <li className={`${styles.step} ${stepClass('Final')}`}>
            3. {current === 'Cancelled' ? 'Cancelled' : 'Confirmed'}
          </li>
        </ol>

        <h3 style={{ marginBottom: '0.25rem' }}>Status History</h3>
        <ul className={styles.historyList}>
          {statusData.history.map((entry, idx) => (
            <li key={`${entry.status}-${entry.occurredAt}-${idx}`} className={styles.historyItem}>
              <strong>{entry.status}</strong>
              <span className={styles.meta}>{formatTimestamp(entry.occurredAt)}</span>
            </li>
          ))}
        </ul>
      </div>

      {orderDetails && (
        <div className={styles.card}>
          <h3 style={{ marginTop: 0 }}>Order Summary</h3>
          <p className={styles.meta}>
            Total: <strong>{formatMinorUnits(orderDetails.totalCents, orderDetails.currency)}</strong>
          </p>
          <ul>
            {orderDetails.items.map((item) => (
              <li key={item.productId}>
                {item.nameSnapshot || item.name || item.sku} &times; {item.quantity} (
                {formatMinorUnits(item.unitPriceCents, orderDetails.currency)})
              </li>
            ))}
          </ul>
        </div>
      )}

      <Link to="/orders">&larr; All My Orders</Link>
    </section>
  );
}
