import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useEffect, useMemo, useRef, useState } from 'react';
import { Link, useNavigate } from 'react-router-dom';
import { clearCart, getCart } from '../api/cart';
import { ApiError } from '../api/errors';
import { createOrder, type CreateOrderInput } from '../api/orders';
import { ErrorBanner } from '../components/ErrorBanner';
import {
  clearCheckoutAttempt,
  createFreshCheckoutAttempt,
  getOrCreateCheckoutAttempt,
  loadCheckoutAttempt,
  saveCheckoutAttempt,
  type CheckoutAttempt,
} from '../lib/checkoutStorage';
import { formatMinorUnits } from '../lib/money';
import { queryKeys } from '../lib/queryKeys';
import styles from './CheckoutPage.module.css';

function isAmbiguousOutcome(err: unknown): boolean {
  if (!(err instanceof ApiError)) return true;
  return (
    err.kind === 'network' ||
    err.kind === 'timeout' ||
    (err.kind === 'http' && (err.status === 502 || err.status === 503 || err.status === 504))
  );
}

interface CheckoutPageProps {
  userId: string;
}

export function CheckoutPage({ userId }: CheckoutPageProps) {
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const cartKey = queryKeys.cart(userId);

  const [attempt, setAttempt] = useState<CheckoutAttempt | null>(() =>
    loadCheckoutAttempt(userId),
  );
  const [isSubmitting, setIsSubmitting] = useState(false);
  const [submitError, setSubmitError] = useState<unknown>(null);
  const [cooldownSeconds, setCooldownSeconds] = useState(0);
  const submittingRef = useRef(false);

  const cartQuery = useQuery({
    queryKey: cartKey,
    queryFn: ({ signal }) => getCart(signal),
    staleTime: 10_000,
  });

  const cart = cartQuery.data;
  const hasStale = Boolean(cart && (cart.stale || cart.items.some((i) => i.stale)));
  const hasUnavailable = Boolean(cart && cart.items.some((i) => !i.available));
  const currencies = cart ? Object.entries(cart.subtotalsByCurrency) : [];
  const hasMultipleCurrencies = currencies.length > 1;
  const activeCurrency = currencies[0]?.[0] ?? 'USD';
  const activeTotalCents = currencies[0]?.[1] ?? 0;

  const cartPayload: CreateOrderInput | null = useMemo(() => {
    if (!cart || cart.items.length === 0 || hasUnavailable || hasMultipleCurrencies || hasStale) {
      return null;
    }
    const items = cart.items
      .filter((i) => i.available && i.unitPriceCents !== null)
      .map((i) => ({
        productId: i.productId,
        quantity: i.quantity,
        expectedUnitPriceCents: i.unitPriceCents!,
      }));
    if (items.length === 0) return null;
    return { expectedCurrency: activeCurrency, items };
  }, [cart, hasUnavailable, hasMultipleCurrencies, hasStale, activeCurrency]);

  // Synchronize persisted checkout attempt when cart loads (without overwriting uncertain attempts)
  useEffect(() => {
    if (!cartPayload) return;
    const synced = getOrCreateCheckoutAttempt(userId, cartPayload);
    setAttempt(synced);
  }, [userId, cartPayload]);

  // Countdown timer for HTTP 429 Retry-After
  useEffect(() => {
    if (cooldownSeconds <= 0) return;
    const timer = setTimeout(() => {
      setCooldownSeconds((prev) => Math.max(0, prev - 1));
    }, 1000);
    return () => clearTimeout(timer);
  }, [cooldownSeconds]);

  const executeOrderSubmit = async (targetAttempt: CheckoutAttempt) => {
    if (submittingRef.current) {
      return;
    }
    submittingRef.current = true;
    setIsSubmitting(true);
    setSubmitError(null);

    const inProgress: CheckoutAttempt = { ...targetAttempt, state: 'submitting' };
    saveCheckoutAttempt(userId, inProgress);
    setAttempt(inProgress);

    try {
      const result = await createOrder(targetAttempt.payload, targetAttempt.idempotencyKey);
      clearCheckoutAttempt(userId);
      setAttempt(null);

      // Best-effort clear cart (order-service and cart-service are decoupled)
      try {
        await clearCart();
      } catch {
        // Non-fatal: order is already durably accepted
      }
      void queryClient.invalidateQueries({ queryKey: cartKey });
      void queryClient.invalidateQueries({ queryKey: ['orders', userId] });

      navigate(`/orders/${result.order.id}`, {
        replace: true,
        state: {
          justCreated: true,
          replayed: result.replayed,
          initialOrder: result.order,
        },
      });
    } catch (err) {
      setSubmitError(err);
      if (err instanceof ApiError && err.status === 409) {
        const nextAttempt: CheckoutAttempt = { ...targetAttempt, state: 'price_changed' };
        saveCheckoutAttempt(userId, nextAttempt);
        setAttempt(nextAttempt);
        void cartQuery.refetch();
      } else if (err instanceof ApiError && err.status === 429) {
        const nextAttempt: CheckoutAttempt = { ...targetAttempt, state: 'idle' };
        saveCheckoutAttempt(userId, nextAttempt);
        setAttempt(nextAttempt);
        setCooldownSeconds(err.retryAfterSeconds ?? 3);
      } else if (isAmbiguousOutcome(err)) {
        const uncertain: CheckoutAttempt = { ...targetAttempt, state: 'uncertain' };
        saveCheckoutAttempt(userId, uncertain);
        setAttempt(uncertain);
      } else {
        const idle: CheckoutAttempt = { ...targetAttempt, state: 'idle' };
        saveCheckoutAttempt(userId, idle);
        setAttempt(idle);
      }
    } finally {
      submittingRef.current = false;
      setIsSubmitting(false);
    }
  };

  const isUncertain = attempt?.state === 'uncertain' || attempt?.state === 'submitting';
  const isPriceChanged = attempt?.state === 'price_changed';

  if (cartQuery.isLoading && !attempt) {
    return (
      <section role="status">
        <h1>Checkout</h1>
        <p>Preparing checkout summary...</p>
      </section>
    );
  }

  if (cartQuery.isError && !attempt) {
    return (
      <section>
        <h1>Checkout</h1>
        <ErrorBanner
          error={cartQuery.error}
          title="Could not load cart for checkout"
          onRetry={() => void cartQuery.refetch()}
        />
      </section>
    );
  }

  if (!isUncertain && (!cart || cart.items.length === 0)) {
    return (
      <section>
        <h1>Checkout</h1>
        <div className={styles.card} role="status">
          <p>Your cart is empty.</p>
          <Link to="/">Return to Search &rarr;</Link>
        </div>
      </section>
    );
  }

  const canSubmitFresh =
    Boolean(attempt) &&
    !isSubmitting &&
    cooldownSeconds === 0 &&
    !hasStale &&
    !hasUnavailable &&
    !hasMultipleCurrencies &&
    !isPriceChanged;

  return (
    <section aria-labelledby="checkout-heading">
      <h1 id="checkout-heading">Checkout</h1>

      {isUncertain && attempt && (
        <div className={styles.uncertainCard} role="alert">
          <strong>Previous checkout outcome is uncertain</strong>
          <p style={{ margin: 0 }}>
            We did not receive a final confirmation for your last order attempt (timeout or
            connection interruption). To prevent duplicate orders, we locked this attempt&apos;s{' '}
            <code>Idempotency-Key</code>.
          </p>
          <span className={styles.meta}>
            Attempt key: <code>{attempt.idempotencyKey}</code>
          </span>
          <div className={styles.btnRow}>
            <button
              type="button"
              className={styles.primaryBtn}
              style={{ width: 'auto' }}
              disabled={isSubmitting}
              aria-busy={isSubmitting}
              onClick={() => void executeOrderSubmit(attempt)}
            >
              {isSubmitting ? 'Retrying...' : 'Retry Safely (Same Key)'}
            </button>
            <Link to="/orders" className={styles.secondaryBtn}>
              Check My Orders
            </Link>
            <button
              type="button"
              className={styles.secondaryBtn}
              disabled={isSubmitting}
              onClick={() => {
                clearCheckoutAttempt(userId);
                setAttempt(cartPayload ? createFreshCheckoutAttempt(userId, cartPayload) : null);
                setSubmitError(null);
              }}
            >
              Clear Attempt (I Checked Orders)
            </button>
          </div>
        </div>
      )}

      {isPriceChanged && (
        <div className={styles.warningBanner} role="alert">
          <strong>Prices or currency changed</strong>
          <span>
            The catalog price changed since your cart was loaded. Review the refreshed total below
            and confirm to start a fresh checkout attempt.
          </span>
          <div className={styles.btnRow}>
            <button
              type="button"
              className={styles.secondaryBtn}
              onClick={() => {
                if (cartPayload) {
                  const fresh = createFreshCheckoutAttempt(userId, cartPayload);
                  setAttempt(fresh);
                  setSubmitError(null);
                } else {
                  void cartQuery.refetch();
                }
              }}
            >
              Accept Updated Prices
            </button>
          </div>
        </div>
      )}

      {hasStale && (
        <div className={styles.warningBanner} role="alert">
          <strong>Cached prices detected</strong>
          <span>Refresh authoritative prices before placing your order.</span>
          <div className={styles.btnRow}>
            <button
              type="button"
              className={styles.secondaryBtn}
              onClick={() => void cartQuery.refetch()}
            >
              Refresh Prices
            </button>
          </div>
        </div>
      )}

      {hasUnavailable && (
        <div className={styles.warningBanner} role="alert">
          <strong>Unavailable items in cart</strong>
          <span>
            Please <Link to="/cart">remove unavailable items</Link> before checking out.
          </span>
        </div>
      )}

      {hasMultipleCurrencies && (
        <div className={styles.warningBanner} role="alert">
          <strong>Multiple currencies in cart</strong>
          <span>
            FlashCart orders require a single currency. Please <Link to="/cart">edit your cart</Link>.
          </span>
        </div>
      )}

      {submitError !== null && !isUncertain && (
        <ErrorBanner error={submitError} title="Checkout request failed" />
      )}

      <div className={styles.layout}>
        <div className={styles.card}>
          <h2 style={{ marginTop: 0 }}>Order Items</h2>
          {(cart?.items ?? []).map((item) => (
            <div key={item.productId} className={styles.itemRow}>
              <div>
                <strong>{item.name || item.sku || item.productId}</strong>
                <div className={styles.meta}>Qty: {item.quantity}</div>
              </div>
              <div>
                {item.lineTotalCents !== null && item.currency
                  ? formatMinorUnits(item.lineTotalCents, item.currency)
                  : '—'}
              </div>
            </div>
          ))}
        </div>

        <aside className={styles.card} aria-label="Checkout summary">
          <h2 style={{ marginTop: 0 }}>Summary</h2>
          <div className={styles.totalRow}>
            <span>Total ({activeCurrency})</span>
            <span>{formatMinorUnits(activeTotalCents, activeCurrency)}</span>
          </div>
          {attempt && (
            <p className={styles.meta}>
              Idempotency-Key: <code>{attempt.idempotencyKey.slice(0, 13)}...</code>
            </p>
          )}
          <button
            type="button"
            className={styles.primaryBtn}
            disabled={!canSubmitFresh || isUncertain}
            aria-busy={isSubmitting}
            onClick={() => {
              if (attempt) {
                void executeOrderSubmit(attempt);
              }
            }}
          >
            {isSubmitting
              ? 'Placing Order...'
              : cooldownSeconds > 0
                ? `Rate limited — retry in ${cooldownSeconds}s`
                : 'Place Order'}
          </button>
          <p className={styles.meta} style={{ marginTop: '0.75rem' }}>
            Orders are processed asynchronously (HTTP 202). You will be redirected to live status
            tracking immediately.
          </p>
        </aside>
      </div>
    </section>
  );
}
