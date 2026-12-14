import '@testing-library/jest-dom/vitest';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { MemoryRouter, Route, Routes } from 'react-router-dom';
import { afterEach, describe, expect, it, vi } from 'vitest';
import * as catalogApi from '../api/catalog';
import { SearchPage } from '../pages/SearchPage';

const CAT_ID = 'ffd8aa34-b1cd-4963-84af-937d3dc9af00';
const PROD_ID = '3bcefa68-ee8b-4a7a-9c67-106f90bc67e4';

function renderSearch(initialUrl = '/') {
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
  });
  return render(
    <QueryClientProvider client={queryClient}>
      <MemoryRouter initialEntries={[initialUrl]}>
        <Routes>
          <Route path="/" element={<SearchPage />} />
          <Route path="/products/:id" element={<div>PDP</div>} />
        </Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

describe('SearchPage', () => {
  afterEach(() => {
    cleanup();
    vi.restoreAllMocks();
  });

  it('debounces search input by 300ms, applies filters, and renders XSS-safe highlights', async () => {
    vi.spyOn(catalogApi, 'listCategories').mockResolvedValue([
      { id: CAT_ID, name: 'Audio', slug: 'audio' },
    ]);
    const searchSpy = vi.spyOn(catalogApi, 'searchProducts').mockResolvedValue({
      items: [
        {
          id: PROD_ID,
          sku: 'AUDIO-001',
          name: 'Studio Headphones',
          description: 'Noise cancelling',
          priceCents: 2499,
          currency: 'USD',
          categoryId: CAT_ID,
          status: 'ACTIVE',
          highlights: {
            name: ['Studio <em>Headphones</em> <script>alert(1)</script>'],
          },
        },
      ],
      page: 0,
      size: 12,
      totalElements: 1,
      totalPages: 1,
      hasNext: false,
      hasPrevious: false,
    });

    const { container } = renderSearch();

    await screen.findByText(/Studio/i);

    // Safe highlight: <mark> rendered, <script> escaped as text, zero <script> elements in DOM
    expect(container.querySelector('mark')?.textContent).toBe('Headphones');
    expect(container.querySelector('script')).toBeNull();
    expect(screen.getByText(/<script>alert\(1\)<\/script>/)).toBeInTheDocument();

    // Type query and wait > 300ms debounce
    const input = screen.getByRole('searchbox', { name: 'Search' });
    fireEvent.change(input, { target: { value: 'headphones' } });
    // Immediately after change (<300ms), search is not yet called with 'headphones'
    expect(searchSpy).toHaveBeenCalledTimes(1);

    await waitFor(
      () => {
        expect(searchSpy).toHaveBeenLastCalledWith(
          expect.objectContaining({ q: 'headphones' }),
          expect.any(AbortSignal),
        );
      },
      { timeout: 1000 },
    );

    // Open collapsible filters panel and apply currency filter
    fireEvent.click(screen.getByRole('button', { name: /Filters & Sort/i }));
    fireEvent.change(screen.getByLabelText('Currency'), { target: { value: 'USD' } });
    await waitFor(() => {
      expect(searchSpy).toHaveBeenLastCalledWith(
        expect.objectContaining({ q: 'headphones', currency: 'USD' }),
        expect.any(AbortSignal),
      );
    });
  });
});
