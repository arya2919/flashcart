import '@testing-library/jest-dom/vitest';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { MemoryRouter } from 'react-router-dom';
import { afterEach, describe, expect, it, vi } from 'vitest';
import * as cartApi from '../api/cart';
import { ApiError } from '../api/errors';
import type { CartResponse } from '../api/schemas';
import { CartPage } from '../pages/CartPage';

const PROD_1 = '3bcefa68-ee8b-4a7a-9c67-106f90bc67e4';
const PROD_2 = '5d4db82d-6469-4729-bedf-33712b6c4868';

function renderCart(initialCart: CartResponse) {
  vi.spyOn(cartApi, 'getCart').mockResolvedValue(initialCart);
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
  });
  return render(
    <QueryClientProvider client={queryClient}>
      <MemoryRouter>
        <CartPage userId="dev-user-1" />
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

describe('CartPage', () => {
  afterEach(() => {
    cleanup();
    vi.restoreAllMocks();
  });

  it('applies optimistic quantity update and rolls back cleanly on server error', async () => {
    const initialCart: CartResponse = {
      userId: 'dev-user-1',
      items: [
        {
          productId: PROD_1,
          sku: 'SKU-1',
          name: 'Headphones',
          unitPriceCents: 2500,
          currency: 'USD',
          quantity: 1,
          lineTotalCents: 2500,
          available: true,
          stale: false,
        },
      ],
      itemCount: 1,
      totalQuantity: 1,
      subtotalsByCurrency: { USD: 2500 },
      stale: false,
    };

    let rejectUpdate!: (err: unknown) => void;
    vi.spyOn(cartApi, 'updateCartItem').mockImplementation(
      () =>
        new Promise((_resolve, reject) => {
          rejectUpdate = reject;
        }),
    );

    renderCart(initialCart);
    expect(await screen.findByText('Shopping Cart (1 items)')).toBeInTheDocument();

    // Trigger optimistic +1
    const incBtn = screen.getByRole('button', { name: /Increase quantity for Headphones/i });
    fireEvent.click(incBtn);

    // Immediately reflects optimistic quantity 2 and subtotal $50.00, while button is disabled (concurrent guard)
    await waitFor(() => {
      expect(screen.getByText('Shopping Cart (2 items)')).toBeInTheDocument();
      expect(incBtn).toBeDisabled();
    });

    // Fail server mutation -> rolls back to 1 item and shows error banner
    rejectUpdate(new ApiError({ kind: 'http', status: 500, message: 'Redis timeout' }));

    await waitFor(() => {
      expect(screen.getByText('Shopping Cart (1 items)')).toBeInTheDocument();
      expect(screen.getByRole('alert')).toHaveTextContent('Redis timeout');
    });
  });

  it('displays stale price warnings, unavailable products, and currency-grouped subtotals', async () => {
    const mixedCart: CartResponse = {
      userId: 'dev-user-1',
      items: [
        {
          productId: PROD_1,
          sku: 'SKU-USD',
          name: 'US Keyboard',
          unitPriceCents: 10000,
          currency: 'USD',
          quantity: 1,
          lineTotalCents: 10000,
          available: true,
          stale: true,
        },
        {
          productId: PROD_2,
          sku: 'SKU-EUR',
          name: 'EU Mouse',
          unitPriceCents: 4000,
          currency: 'EUR',
          quantity: 1,
          lineTotalCents: 4000,
          available: false,
          stale: false,
        },
      ],
      itemCount: 2,
      totalQuantity: 2,
      subtotalsByCurrency: { USD: 10000, EUR: 4000 },
      stale: true,
    };

    renderCart(mixedCart);

    expect(await screen.findByText(/Cached prices shown/i)).toBeInTheDocument();
    expect(screen.getByText('Stale price')).toBeInTheDocument();
    expect(screen.getByText('Unavailable')).toBeInTheDocument();
    const summary = screen.getByLabelText('Cart summary');
    expect(within(summary).getByText('$100.00')).toBeInTheDocument();
    expect(within(summary).getByText('€40.00')).toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'Proceed to Checkout' })).toHaveAttribute(
      'aria-disabled',
      'true',
    );
  });
});
