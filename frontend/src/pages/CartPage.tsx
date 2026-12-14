import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { useRef, useState } from 'react';
import { Link } from 'react-router-dom';
import { clearCart, getCart, removeCartItem, updateCartItem } from '../api/cart';
import type { CartItemResponse, CartResponse } from '../api/schemas';
import { ErrorBanner } from '../components/ErrorBanner';
import { formatMinorUnits } from '../lib/money';
import { queryKeys } from '../lib/queryKeys';
import styles from './CartPage.module.css';

function recomputeCart(prev: CartResponse, nextItems: CartItemResponse[]): CartResponse {
  const subtotalsByCurrency: Record<string, number> = {};
  let totalQuantity = 0;

  for (const item of nextItems) {
    totalQuantity += item.quantity;
    if (item.available && item.unitPriceCents !== null && item.currency) {
      const lineTotal = item.unitPriceCents * item.quantity;
      subtotalsByCurrency[item.currency] = (subtotalsByCurrency[item.currency] ?? 0) + lineTotal;
    }
  }

  return {
    ...prev,
    items: nextItems,
    itemCount: nextItems.length,
    totalQuantity,
    subtotalsByCurrency,
  };
}

interface CartPageProps {
  userId: string;
}

export function CartPage({ userId }: CartPageProps) {
  const queryClient = useQueryClient();
  const [mutationError, setMutationError] = useState<unknown>(null);
  const [pendingProductIds, setPendingProductIds] = useState<Set<string>>(() => new Set());
  const activeMutationsRef = useRef(0);

  const cartKey = queryKeys.cart(userId);

  const cartQuery = useQuery({
    queryKey: cartKey,
    queryFn: ({ signal }) => getCart(signal),
    staleTime: 10_000,
  });

  const markPending = (productId: string, pending: boolean) => {
    setPendingProductIds((prev) => {
      const next = new Set(prev);
      if (pending) next.add(productId);
      else next.delete(productId);
      return next;
    });
  };

  const updateQtyMutation = useMutation({
    mutationFn: ({ productId, quantity }: { productId: string; quantity: number }) =>
      updateCartItem(productId, quantity),
    onMutate: async ({ productId, quantity }) => {
      setMutationError(null);
      activeMutationsRef.current += 1;
      markPending(productId, true);
      await queryClient.cancelQueries({ queryKey: cartKey });
      const previousCart = queryClient.getQueryData<CartResponse>(cartKey);

      if (previousCart) {
        const nextItems = previousCart.items.map((item) =>
          item.productId === productId
            ? {
                ...item,
                quantity,
                lineTotalCents:
                  item.unitPriceCents !== null ? item.unitPriceCents * quantity : null,
              }
            : item,
        );
        queryClient.setQueryData(cartKey, recomputeCart(previousCart, nextItems));
      }
      return { previousCart, productId };
    },
    onError: (err, _vars, context) => {
      setMutationError(err);
      if (context?.previousCart) {
        queryClient.setQueryData(cartKey, context.previousCart);
      }
    },
    onSuccess: (serverCart) => {
      if (activeMutationsRef.current <= 1) {
        queryClient.setQueryData(cartKey, serverCart);
      }
    },
    onSettled: (_data, _err, vars) => {
      markPending(vars.productId, false);
      activeMutationsRef.current = Math.max(0, activeMutationsRef.current - 1);
      if (activeMutationsRef.current === 0) {
        void queryClient.invalidateQueries({ queryKey: cartKey });
      }
    },
  });

  const removeMutation = useMutation({
    mutationFn: (productId: string) => removeCartItem(productId),
    onMutate: async (productId) => {
      setMutationError(null);
      activeMutationsRef.current += 1;
      markPending(productId, true);
      await queryClient.cancelQueries({ queryKey: cartKey });
      const previousCart = queryClient.getQueryData<CartResponse>(cartKey);

      if (previousCart) {
        const nextItems = previousCart.items.filter((item) => item.productId !== productId);
        queryClient.setQueryData(cartKey, recomputeCart(previousCart, nextItems));
      }
      return { previousCart, productId };
    },
    onError: (err, _productId, context) => {
      setMutationError(err);
      if (context?.previousCart) {
        queryClient.setQueryData(cartKey, context.previousCart);
      }
    },
    onSuccess: (serverCart) => {
      if (activeMutationsRef.current <= 1) {
        queryClient.setQueryData(cartKey, serverCart);
      }
    },
    onSettled: (_data, _err, productId) => {
      markPending(productId, false);
      activeMutationsRef.current = Math.max(0, activeMutationsRef.current - 1);
      if (activeMutationsRef.current === 0) {
        void queryClient.invalidateQueries({ queryKey: cartKey });
      }
    },
  });

  const clearMutation = useMutation({
    mutationFn: () => clearCart(),
    onMutate: async () => {
      setMutationError(null);
      activeMutationsRef.current += 1;
      await queryClient.cancelQueries({ queryKey: cartKey });
      const previousCart = queryClient.getQueryData<CartResponse>(cartKey);
      if (previousCart) {
        queryClient.setQueryData(cartKey, recomputeCart(previousCart, []));
      }
      return { previousCart };
    },
    onError: (err, _vars, context) => {
      setMutationError(err);
      if (context?.previousCart) {
        queryClient.setQueryData(cartKey, context.previousCart);
      }
    },
    onSettled: () => {
      activeMutationsRef.current = Math.max(0, activeMutationsRef.current - 1);
      if (activeMutationsRef.current === 0) {
        void queryClient.invalidateQueries({ queryKey: cartKey });
      }
    },
  });

  if (cartQuery.isLoading) {
    return (
      <section role="status">
        <h1>Shopping Cart</h1>
        <p>Loading your cart...</p>
      </section>
    );
  }

  if (cartQuery.isError) {
    return (
      <section>
        <h1>Shopping Cart</h1>
        <ErrorBanner
          error={cartQuery.error}
          title="Could not load cart"
          onRetry={() => cartQuery.refetch()}
        />
      </section>
    );
  }

  const cart = cartQuery.data;
  if (!cart || cart.items.length === 0) {
    return (
      <section>
        <h1>Shopping Cart</h1>
        <div className={styles.empty} role="status">
          <p>Your cart is empty.</p>
          <Link to="/">Browse products &rarr;</Link>
        </div>
      </section>
    );
  }

  const hasStale = cart.stale || cart.items.some((item) => item.stale);
  const hasUnavailable = cart.items.some((item) => !item.available);
  const currencies = Object.entries(cart.subtotalsByCurrency);
  const hasMultipleCurrencies = currencies.length > 1;
  const checkoutBlocked = hasStale || hasUnavailable || hasMultipleCurrencies;

  return (
    <section aria-labelledby="cart-heading">
      <h1 id="cart-heading">Shopping Cart ({cart.totalQuantity} items)</h1>

      {mutationError !== null && (
        <ErrorBanner error={mutationError} title="Cart update failed — changes rolled back" />
      )}

      {hasStale && (
        <div className={styles.warningBanner} role="alert">
          <span>
            <strong>Cached prices shown:</strong> Catalog is temporarily degraded. Refresh prices
            before checking out.
          </span>
          <button
            type="button"
            className={styles.refreshBtn}
            onClick={() => void cartQuery.refetch()}
          >
            Refresh Prices
          </button>
        </div>
      )}

      {hasUnavailable && (
        <div className={styles.warningBanner} role="alert">
          <span>
            Some items in your cart are currently unavailable. Remove them to proceed to checkout.
          </span>
        </div>
      )}

      {hasMultipleCurrencies && (
        <div className={styles.warningBanner} role="alert">
          <span>
            Orders must use a single currency. Keep items in one currency before checking out.
          </span>
        </div>
      )}

      <div className={styles.layout}>
        <div className={styles.list}>
          {cart.items.map((item) => {
            const isItemBusy = pendingProductIds.has(item.productId) || clearMutation.isPending;
            return (
              <article
                key={item.productId}
                className={`${styles.itemCard} ${!item.available ? styles.itemUnavailable : ''}`}
              >
                <div className={styles.itemInfo}>
                  <Link to={`/products/${item.productId}`} className={styles.itemName}>
                    {item.name || item.sku || item.productId}
                  </Link>
                  <span className={styles.meta}>
                    {item.sku ? `SKU: ${item.sku} · ` : ''}
                    {item.unitPriceCents !== null && item.currency
                      ? `${formatMinorUnits(item.unitPriceCents, item.currency)} each`
                      : 'Price unavailable'}
                  </span>
                  <div className={styles.badgeRow}>
                    {item.stale && <span className={styles.badgeStale}>Stale price</span>}
                    {!item.available && (
                      <span className={styles.badgeUnavailable}>Unavailable</span>
                    )}
                  </div>
                </div>

                <div className={styles.controls}>
                  <button
                    type="button"
                    className={styles.qtyBtn}
                    aria-label={`Decrease quantity for ${item.name || item.productId}`}
                    disabled={isItemBusy || item.quantity <= 1}
                    onClick={() =>
                      updateQtyMutation.mutate({
                        productId: item.productId,
                        quantity: item.quantity - 1,
                      })
                    }
                  >
                    &minus;
                  </button>
                  <span className={styles.qtyValue} aria-live="polite">
                    {item.quantity}
                  </span>
                  <button
                    type="button"
                    className={styles.qtyBtn}
                    aria-label={`Increase quantity for ${item.name || item.productId}`}
                    disabled={isItemBusy || !item.available || item.quantity >= 99}
                    onClick={() =>
                      updateQtyMutation.mutate({
                        productId: item.productId,
                        quantity: item.quantity + 1,
                      })
                    }
                  >
                    +
                  </button>
                  <span className={styles.lineTotal}>
                    {item.lineTotalCents !== null && item.currency
                      ? formatMinorUnits(item.lineTotalCents, item.currency)
                      : '—'}
                  </span>
                  <button
                    type="button"
                    className={styles.removeBtn}
                    disabled={isItemBusy}
                    onClick={() => removeMutation.mutate(item.productId)}
                  >
                    Remove
                  </button>
                </div>
              </article>
            );
          })}
        </div>

        <aside className={styles.summary} aria-label="Cart summary">
          <h2 className={styles.summaryTitle}>Subtotals by Currency</h2>
          {currencies.length === 0 ? (
            <p className={styles.meta}>No purchasable items</p>
          ) : (
            currencies.map(([cur, cents]) => (
              <div key={cur} className={styles.subtotalRow}>
                <span>{cur}</span>
                <span>{formatMinorUnits(cents, cur)}</span>
              </div>
            ))
          )}

          <Link
            to="/checkout"
            aria-disabled={checkoutBlocked}
            className={`${styles.checkoutBtn} ${checkoutBlocked ? styles.checkoutBtnDisabled : ''}`}
          >
            Proceed to Checkout
          </Link>

          <button
            type="button"
            className={styles.clearBtn}
            disabled={clearMutation.isPending}
            onClick={() => clearMutation.mutate()}
          >
            Clear Cart
          </button>
        </aside>
      </div>
    </section>
  );
}
