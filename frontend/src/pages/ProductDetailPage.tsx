import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { useEffect, useRef, useState } from 'react';
import { Link, useParams } from 'react-router-dom';
import { addCartItem } from '../api/cart';
import { getProduct } from '../api/catalog';
import { ErrorBanner } from '../components/ErrorBanner';
import { ProductVisual } from '../components/ProductVisual';
import { formatMinorUnits } from '../lib/money';
import { queryKeys } from '../lib/queryKeys';
import styles from './ProductDetailPage.module.css';

function createIdempotencyKey(): string {
  if (typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function') {
    return crypto.randomUUID();
  }
  return `cart-add-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;
}

interface ProductDetailPageProps {
  userId: string;
}

export function ProductDetailPage({ userId }: ProductDetailPageProps) {
  const { id = '' } = useParams();
  const queryClient = useQueryClient();
  const [quantity, setQuantity] = useState(1);
  const [addedBanner, setAddedBanner] = useState<string | null>(null);

  // Preserve the same Idempotency-Key across retries of a failed add-to-cart attempt;
  // mint a new key only after success or when product/quantity changes.
  const pendingKeyRef = useRef<{ productId: string; quantity: number; key: string } | null>(null);

  useEffect(() => {
    pendingKeyRef.current = null;
    setAddedBanner(null);
  }, [id, quantity]);

  const productQuery = useQuery({
    queryKey: queryKeys.product(id),
    queryFn: ({ signal }) => getProduct(id, signal),
    enabled: Boolean(id),
    staleTime: 30_000,
  });

  const addMutation = useMutation({
    mutationFn: async (input: { productId: string; quantity: number }) => {
      if (
        !pendingKeyRef.current ||
        pendingKeyRef.current.productId !== input.productId ||
        pendingKeyRef.current.quantity !== input.quantity
      ) {
        pendingKeyRef.current = {
          productId: input.productId,
          quantity: input.quantity,
          key: createIdempotencyKey(),
        };
      }
      return addCartItem(input, pendingKeyRef.current.key);
    },
    onSuccess: (updatedCart) => {
      // Rotate key after confirmed success so a subsequent intentional click adds again.
      pendingKeyRef.current = null;
      queryClient.setQueryData(queryKeys.cart(userId), updatedCart);
      void queryClient.invalidateQueries({ queryKey: queryKeys.cart(userId) });
      setAddedBanner(`Added ${quantity} item(s) to cart.`);
    },
  });

  if (productQuery.isLoading) {
    return (
      <section role="status">
        <p>Loading product details...</p>
      </section>
    );
  }

  if (productQuery.isError) {
    return (
      <section>
        <Link to="/" className={styles.backLink}>
          &larr; Back to search
        </Link>
        <ErrorBanner
          error={productQuery.error}
          title="Could not load product"
          onRetry={() => productQuery.refetch()}
        />
      </section>
    );
  }

  const product = productQuery.data;
  if (!product) {
    return null;
  }

  const isActive = product.status === 'ACTIVE';

  return (
    <section>
      <Link to="/" className={styles.backLink}>
        &larr; Back to search
      </Link>

      <article className={styles.card}>
        <ProductVisual sku={product.sku} name={product.name} />
        <div>
        <div className={styles.headerRow}>
          <h1 className={styles.title}>{product.name}</h1>
          <span
            className={`${styles.statusBadge} ${!isActive ? styles.statusUnavailable : ''}`}
          >
            {product.status}
          </span>
        </div>

        <div className={styles.meta}>
          SKU: <code>{product.sku}</code> · Currency: {product.currency}
        </div>

        <div className={styles.price}>
          {formatMinorUnits(product.priceCents, product.currency)}
        </div>

        {product.description && <p>{product.description}</p>}

        {!isActive && (
          <p role="status">This product is currently unavailable and cannot be added to cart.</p>
        )}

        <div className={styles.actions}>
          <div className={styles.qtyField}>
            <label htmlFor="pdp-quantity">Quantity</label>
            <input
              id="pdp-quantity"
              type="number"
              min={1}
              max={99}
              className={styles.qtyInput}
              value={quantity}
              disabled={!isActive || addMutation.isPending}
              onChange={(e) => {
                const parsed = Number.parseInt(e.target.value, 10);
                setQuantity(Number.isFinite(parsed) ? Math.min(99, Math.max(1, parsed)) : 1);
              }}
            />
          </div>

          <button
            type="button"
            className={styles.addBtn}
            disabled={!isActive || addMutation.isPending}
            aria-busy={addMutation.isPending}
            onClick={() => {
              setAddedBanner(null);
              addMutation.mutate({ productId: product.id, quantity });
            }}
          >
            {addMutation.isPending ? 'Adding...' : 'Add to Cart'}
          </button>
        </div>

        {addMutation.isError && (
          <div style={{ marginTop: '1rem' }}>
            <ErrorBanner
              error={addMutation.error}
              title="Could not add item to cart"
              onRetry={() => addMutation.mutate({ productId: product.id, quantity })}
            />
          </div>
        )}

        {addedBanner && (
          <div className={styles.feedback} role="status" aria-live="polite">
            <span>{addedBanner}</span>
            <Link to="/cart">View Cart &rarr;</Link>
          </div>
        )}
        </div>
      </article>
    </section>
  );
}
