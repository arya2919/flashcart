import '@testing-library/jest-dom/vitest';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { cleanup, fireEvent, render, screen } from '@testing-library/react';
import { MemoryRouter, Route, Routes } from 'react-router-dom';
import { afterEach, describe, expect, it, vi } from 'vitest';
import * as cartApi from '../api/cart';
import * as catalogApi from '../api/catalog';
import { ApiError } from '../api/errors';
import { ProductDetailPage } from '../pages/ProductDetailPage';

const PROD_ID = '3bcefa68-ee8b-4a7a-9c67-106f90bc67e4';

describe('ProductDetailPage', () => {
  afterEach(() => {
    cleanup();
    vi.restoreAllMocks();
  });

  it('displays price/currency and preserves Idempotency-Key across failed add-to-cart retry', async () => {
    vi.spyOn(catalogApi, 'getProduct').mockResolvedValue({
      id: PROD_ID,
      sku: 'K8S-DEMO-001',
      name: 'Demo Headphones',
      description: 'Hi-Fi',
      priceCents: 2499,
      currency: 'USD',
      categoryId: null,
      status: 'ACTIVE',
    });

    const addSpy = vi
      .spyOn(cartApi, 'addCartItem')
      .mockRejectedValueOnce(new ApiError({ kind: 'network', message: 'Temporary drop' }))
      .mockResolvedValueOnce({
        userId: 'dev-user-1',
        items: [
          {
            productId: PROD_ID,
            sku: 'K8S-DEMO-001',
            name: 'Demo Headphones',
            unitPriceCents: 2499,
            currency: 'USD',
            quantity: 1,
            lineTotalCents: 2499,
            available: true,
            stale: false,
          },
        ],
        itemCount: 1,
        totalQuantity: 1,
        subtotalsByCurrency: { USD: 2499 },
        stale: false,
      });

    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
    });

    render(
      <QueryClientProvider client={queryClient}>
        <MemoryRouter initialEntries={[`/products/${PROD_ID}`]}>
          <Routes>
            <Route path="/products/:id" element={<ProductDetailPage userId="dev-user-1" />} />
            <Route path="/cart" element={<div>Cart Route</div>} />
          </Routes>
        </MemoryRouter>
      </QueryClientProvider>,
    );

    expect(await screen.findByText('$24.99')).toBeInTheDocument();

    // First attempt fails
    fireEvent.click(screen.getByRole('button', { name: 'Add to Cart' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('Temporary drop');

    // Retry reuses the EXACT same Idempotency-Key
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }));
    expect(await screen.findByText(/Added 1 item\(s\) to cart/i)).toBeInTheDocument();

    expect(addSpy).toHaveBeenCalledTimes(2);
    const firstKey = addSpy.mock.calls[0]![1];
    const secondKey = addSpy.mock.calls[1]![1];
    expect(firstKey).toBe(secondKey);
  });
});
