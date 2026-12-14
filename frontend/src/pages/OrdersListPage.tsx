import { useQuery } from '@tanstack/react-query';
import { useState } from 'react';
import { Link } from 'react-router-dom';
import { listOrders } from '../api/orders';
import { ErrorBanner } from '../components/ErrorBanner';
import { Pagination } from '../components/Pagination';
import { formatMinorUnits } from '../lib/money';
import { queryKeys } from '../lib/queryKeys';
import styles from './OrdersListPage.module.css';

interface OrdersListPageProps {
  userId: string;
}

export function OrdersListPage({ userId }: OrdersListPageProps) {
  const [page, setPage] = useState(0);

  const ordersQuery = useQuery({
    queryKey: queryKeys.orders(userId, page, 20),
    queryFn: ({ signal }) => listOrders(page, 20, signal),
    staleTime: 10_000,
  });

  if (ordersQuery.isLoading) {
    return (
      <section role="status">
        <h1>My Orders</h1>
        <p>Loading order history...</p>
      </section>
    );
  }

  if (ordersQuery.isError) {
    return (
      <section>
        <h1>My Orders</h1>
        <ErrorBanner
          error={ordersQuery.error}
          title="Could not load orders"
          onRetry={() => void ordersQuery.refetch()}
        />
      </section>
    );
  }

  const data = ordersQuery.data;
  if (!data || data.items.length === 0) {
    return (
      <section>
        <h1>My Orders</h1>
        <div className={styles.empty} role="status">
          <p>You have not placed any orders yet.</p>
          <Link to="/">Browse products &rarr;</Link>
        </div>
      </section>
    );
  }

  return (
    <section aria-labelledby="orders-heading">
      <h1 id="orders-heading">My Orders ({data.totalElements})</h1>
      <div className={styles.list}>
        {data.items.map((order) => (
          <article key={order.id} className={styles.row}>
            <div>
              <Link to={`/orders/${order.id}`}>
                <strong>Order {order.id.slice(0, 8)}...</strong>
              </Link>
              <div className={styles.meta}>
                Status: {order.status} · Placed {new Date(order.createdAt).toLocaleString()}
              </div>
            </div>
            <div>
              <strong>{formatMinorUnits(order.totalCents, order.currency)}</strong>{' '}
              <Link to={`/orders/${order.id}`}>Track &rarr;</Link>
            </div>
          </article>
        ))}
      </div>
      <Pagination
        page={data.page}
        totalPages={data.totalPages}
        totalElements={data.totalElements}
        hasPrevious={data.hasPrevious}
        hasNext={data.hasNext}
        onPageChange={setPage}
      />
    </section>
  );
}
