import { keepPreviousData, useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { useEffect, useState } from 'react';
import { Link, useSearchParams } from 'react-router-dom';
import { addCartItem } from '../api/cart';
import { listCategories, searchProducts } from '../api/catalog';
import { ErrorBanner } from '../components/ErrorBanner';
import { HighlightText } from '../components/HighlightText';
import { Pagination } from '../components/Pagination';
import { ProductVisual } from '../components/ProductVisual';
import { isEngineeringFixtureCategory, isEngineeringFixtureSku } from '../lib/fixtures';
import { formatMinorUnits } from '../lib/money';
import { queryKeys, type SearchQueryParams } from '../lib/queryKeys';
import { useDebouncedValue } from '../lib/useDebouncedValue';
import styles from './SearchPage.module.css';

function parsePriceToCents(raw: string): number | undefined {
  const trimmed = raw.trim();
  if (!trimmed) return undefined;
  const num = Number(trimmed);
  if (!Number.isFinite(num) || num < 0) return undefined;
  return Math.round(num * 100);
}

interface SearchPageProps {
  userId?: string;
}

export function SearchPage({ userId = 'dev-user' }: SearchPageProps) {
  const queryClient = useQueryClient();
  const [searchParams, setSearchParams] = useSearchParams();
  const [filtersOpen, setFiltersOpen] = useState(false);
  const [toastMsg, setToastMsg] = useState<string | null>(null);
  const [addingId, setAddingId] = useState<string | null>(null);

  const urlQ = searchParams.get('q') ?? '';
  const [queryInput, setQueryInput] = useState(urlQ);
  const debouncedQ = useDebouncedValue(queryInput, 300);

  const category = searchParams.get('category') ?? '';
  const currency = searchParams.get('currency') ?? '';
  const minPriceStr = searchParams.get('minPrice') ?? '';
  const maxPriceStr = searchParams.get('maxPrice') ?? '';
  const sort = searchParams.get('sort') ?? '';
  const page = Math.max(0, Number.parseInt(searchParams.get('page') ?? '0', 10) || 0);

  useEffect(() => {
    setQueryInput(urlQ);
  }, [urlQ]);

  useEffect(() => {
    if (debouncedQ !== urlQ) {
      const next = new URLSearchParams(searchParams);
      if (debouncedQ.trim()) {
        next.set('q', debouncedQ.trim());
      } else {
        next.delete('q');
      }
      next.delete('page');
      setSearchParams(next, { replace: true });
    }
  }, [debouncedQ, urlQ, searchParams, setSearchParams]);

  useEffect(() => {
    if (!toastMsg) return;
    const t = setTimeout(() => setToastMsg(null), 3500);
    return () => clearTimeout(t);
  }, [toastMsg]);

  const updateFilter = (key: string, value: string) => {
    const next = new URLSearchParams(searchParams);
    if (value.trim()) {
      next.set(key, value.trim());
      // search-service requires currency when minPrice or maxPrice is supplied
      if ((key === 'minPrice' || key === 'maxPrice') && !next.get('currency')) {
        next.set('currency', 'USD');
      }
    } else {
      next.delete(key);
    }
    if (key !== 'page') {
      next.delete('page');
    }
    setSearchParams(next);
  };

  const resetFilters = () => {
    setQueryInput('');
    setSearchParams({});
  };

  const minCents = parsePriceToCents(minPriceStr);
  const maxCents = parsePriceToCents(maxPriceStr);
  const effectiveCurrency = currency || (minCents !== undefined || maxCents !== undefined ? 'USD' : undefined);

  const queryParams: SearchQueryParams = {
    q: debouncedQ.trim() || undefined,
    category: category || undefined,
    currency: effectiveCurrency,
    minPrice: minCents,
    maxPrice: maxCents,
    sort: sort || undefined,
    page,
    size: 20,
  };

  const categoriesQuery = useQuery({
    queryKey: queryKeys.categories(),
    queryFn: ({ signal }) => listCategories(signal),
    staleTime: 5 * 60 * 1000,
  });

  const searchQuery = useQuery({
    queryKey: queryKeys.search(queryParams),
    queryFn: ({ signal }) => searchProducts(queryParams, signal),
    placeholderData: keepPreviousData,
    staleTime: 15_000,
  });

  const quickAddMutation = useMutation({
    mutationFn: (productId: string) => {
      setAddingId(productId);
      const key =
        typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function'
          ? crypto.randomUUID()
          : `quick-add-${Date.now()}`;
      return addCartItem({ productId, quantity: 1 }, key);
    },
    onSuccess: (updatedCart) => {
      queryClient.setQueryData(queryKeys.cart(userId), updatedCart);
      void queryClient.invalidateQueries({ queryKey: queryKeys.cart(userId) });
      setToastMsg('Added 1 item to cart');
    },
    onSettled: () => {
      setAddingId(null);
    },
  });

  const categoryNameMap = new Map((categoriesQuery.data ?? []).map((c) => [c.id, c.name]));
  const storefrontCategories = (categoriesQuery.data ?? []).filter(
    (c) => !isEngineeringFixtureCategory(c.name),
  );
  // Isolate internal DEMO-*, BENCH-*, K8S-DRILL-* fixtures from ordinary storefront browsing
  // while keeping all backend records intact for engineering experiments & audits.
  const visibleItems = (searchQuery.data?.items ?? []).filter(
    (item) => !isEngineeringFixtureSku(item.sku),
  );

  const hasFilters = Boolean(
    queryInput || category || currency || minPriceStr || maxPriceStr || sort,
  );

  return (
    <div>
      {/* 1. Dark Navy Two-Column Hero */}
      <section className={styles.hero} aria-label="Storefront hero">
        <div className={styles.heroInner}>
          <div>
            <span className={styles.eyebrow}>Distributed E-Commerce Platform · Kubernetes Live</span>
            <h1 className={styles.heroTitle}>Built for speed. Engineered for reliability.</h1>
            <p className={styles.heroSubtitle}>
              Shop modern developer hardware backed by 7 Java 21 microservices, zero-oversell
              PostgreSQL reservations, idempotent checkout Sagas, and live SSE order tracking.
            </p>
            <div className={styles.heroCtas}>
              <a href="#catalog-grid" className={styles.ctaPrimary}>
                Explore Products
              </a>
              <Link to="/lab" className={styles.ctaSecondary}>
                Engineering Lab &rarr;
              </Link>
            </div>
          </div>

          <div className={styles.heroVisual} aria-label="Verified platform highlights">
            <div className={styles.heroMiniCard}>
              <span className={styles.heroMiniTitle}>Inventory Concurrency</span>
              <span className={styles.heroMiniVal}>2,397 ops/s</span>
              <span className={styles.heroMiniSub}>0 oversold · Conditional UPDATE</span>
            </div>
            <div className={styles.heroMiniCard}>
              <span className={styles.heroMiniTitle}>Redis Product Cache</span>
              <span className={styles.heroMiniVal}>99.87% Hit</span>
              <span className={styles.heroMiniSub}>Single-flight + LKG fallback</span>
            </div>
            <div className={styles.heroMiniCard}>
              <span className={styles.heroMiniTitle}>SQL Consistency Audit</span>
              <span className={styles.heroMiniVal}>8 / 8 PASS</span>
              <span className={styles.heroMiniSub}>4 isolated PostgreSQL DBs</span>
            </div>
            <div className={styles.heroMiniCard}>
              <span className={styles.heroMiniTitle}>Live Cluster</span>
              <span className={styles.heroMiniVal}>12 / 12 Pods</span>
              <span className={styles.heroMiniSub}>Traefik · HPA · arm64</span>
            </div>
          </div>
        </div>
      </section>

      <div className={styles.container}>
        {/* 2. Three Compact Feature Highlights */}
        <section className={styles.highlightsBar} aria-label="Platform capabilities">
          <div className={styles.highlightCard}>
            <span className={styles.highlightIcon} aria-hidden="true">⚡</span>
            <div>
              <h2 className={styles.highlightTitle}>Fast Search</h2>
              <p className={styles.highlightDesc}>
                Debounced Elasticsearch full-text queries with XSS-safe highlight snippets.
              </p>
            </div>
          </div>
          <div className={styles.highlightCard}>
            <span className={styles.highlightIcon} aria-hidden="true">🛡️</span>
            <div>
              <h2 className={styles.highlightTitle}>Reliable Checkout</h2>
              <p className={styles.highlightDesc}>
                Persistent Idempotency-Key protection, atomic stock locks, and Saga compensation.
              </p>
            </div>
          </div>
          <div className={styles.highlightCard}>
            <span className={styles.highlightIcon} aria-hidden="true">📡</span>
            <div>
              <h2 className={styles.highlightTitle}>Live Tracking</h2>
              <p className={styles.highlightDesc}>
                Header-authenticated SSE streaming with Last-Event-ID replay and ETag fallback.
              </p>
            </div>
          </div>
        </section>

        {/* 3. Large Search Input & Collapsible Filters */}
        <section className={styles.searchShell} aria-label="Product search and filters">
          <form onSubmit={(e) => e.preventDefault()}>
            <div className={styles.searchBarRow}>
              <div className={styles.searchInputWrap}>
                <label htmlFor="search-q" style={{ position: 'absolute', width: 1, height: 1, overflow: 'hidden' }}>
                  Search
                </label>
                <input
                  id="search-q"
                  type="search"
                  className={styles.searchInput}
                  placeholder="Search headphones, keyboards, 4K displays, Thunderbolt docks..."
                  value={queryInput}
                  onChange={(e) => setQueryInput(e.target.value)}
                />
              </div>
              <button
                type="button"
                className={styles.filterToggleBtn}
                aria-expanded={filtersOpen}
                onClick={() => setFiltersOpen((o) => !o)}
              >
                {filtersOpen ? 'Hide Filters' : 'Filters & Sort'}
              </button>
            </div>

            {filtersOpen && (
              <div className={styles.filtersPanel}>
                <div className={styles.field}>
                  <label className={styles.label} htmlFor="filter-category">
                    Category
                  </label>
                  <select
                    id="filter-category"
                    className={styles.select}
                    value={category}
                    onChange={(e) => updateFilter('category', e.target.value)}
                  >
                    <option value="">All categories</option>
                    {storefrontCategories.map((cat) => (
                      <option key={cat.id} value={cat.id}>
                        {cat.name}
                      </option>
                    ))}
                  </select>
                </div>

                <div className={styles.field}>
                  <label className={styles.label} htmlFor="filter-currency">
                    Currency
                  </label>
                  <select
                    id="filter-currency"
                    className={styles.select}
                    value={currency}
                    onChange={(e) => updateFilter('currency', e.target.value)}
                  >
                    <option value="">All currencies</option>
                    <option value="USD">USD</option>
                    <option value="EUR">EUR</option>
                  </select>
                </div>

                <div className={styles.field}>
                  <label className={styles.label} htmlFor="filter-min-price">
                    Min price
                  </label>
                  <input
                    id="filter-min-price"
                    type="number"
                    min="0"
                    step="0.01"
                    className={styles.input}
                    placeholder="0.00"
                    value={minPriceStr}
                    onChange={(e) => updateFilter('minPrice', e.target.value)}
                  />
                </div>

                <div className={styles.field}>
                  <label className={styles.label} htmlFor="filter-max-price">
                    Max price
                  </label>
                  <input
                    id="filter-max-price"
                    type="number"
                    min="0"
                    step="0.01"
                    className={styles.input}
                    placeholder="600.00"
                    value={maxPriceStr}
                    onChange={(e) => updateFilter('maxPrice', e.target.value)}
                  />
                </div>

                <div className={styles.field}>
                  <label className={styles.label} htmlFor="filter-sort">
                    Sort
                  </label>
                  <select
                    id="filter-sort"
                    className={styles.select}
                    value={sort}
                    onChange={(e) => updateFilter('sort', e.target.value)}
                  >
                    <option value="">Relevance</option>
                    <option value="price_asc">Price: Low to High</option>
                    <option value="price_desc">Price: High to Low</option>
                    <option value="newest">Newest</option>
                  </select>
                </div>
              </div>
            )}
          </form>
        </section>

        {/* 4. Shop by Category */}
        {storefrontCategories.length > 0 && (
          <section aria-labelledby="categories-heading">
            <h2 id="categories-heading" className={styles.sectionHeading}>
              Shop by Category
            </h2>
            <div className={styles.categoriesRow}>
              <button
                type="button"
                className={`${styles.catCard} ${category === '' ? styles.catCardActive : ''}`}
                onClick={() => updateFilter('category', '')}
              >
                <span>✨</span>
                <span>All Products</span>
              </button>
              {storefrontCategories.map((cat) => (
                <button
                  key={cat.id}
                  type="button"
                  className={`${styles.catCard} ${category === cat.id ? styles.catCardActive : ''}`}
                  onClick={() => updateFilter('category', cat.id)}
                >
                  <span>
                    {cat.name.includes('Audio')
                      ? '🎧'
                      : cat.name.includes('Keyboard')
                        ? '⌨️'
                        : cat.name.includes('Display')
                          ? '🖥️'
                          : '🔌'}
                  </span>
                  <span>{cat.name}</span>
                </button>
              ))}
            </div>
          </section>
        )}

        {/* 5. Responsive Product Grid (4-col desktop, 2-col tablet, 1-col mobile) */}
        <section id="catalog-grid" aria-labelledby="catalog-heading">
          <div className={styles.summaryRow}>
            <h2 id="catalog-heading" className={styles.sectionHeading} style={{ margin: 0 }}>
              Featured Products
            </h2>
            <div style={{ display: 'flex', alignItems: 'center', gap: '0.75rem' }}>
              <span aria-live="polite">
                {searchQuery.isLoading ? 'Loading catalog...' : `${visibleItems.length} product(s)`}
              </span>
              {hasFilters && (
                <button type="button" className={styles.clearBtn} onClick={resetFilters}>
                  Clear filters
                </button>
              )}
            </div>
          </div>

          {searchQuery.isError && (
            <ErrorBanner
              error={searchQuery.error}
              title="Could not load catalog"
              onRetry={() => void searchQuery.refetch()}
            />
          )}

          {searchQuery.isLoading && !searchQuery.data && (
            <div className={styles.grid} role="status" aria-label="Loading products">
              {[1, 2, 3, 4].map((n) => (
                <div key={n} className={styles.skeleton} />
              ))}
            </div>
          )}

          {searchQuery.data && visibleItems.length === 0 && (
            <div className={styles.empty} role="status">
              <p>No products matched your filters.</p>
              {hasFilters && (
                <button type="button" className={styles.clearBtn} onClick={resetFilters}>
                  Reset filters
                </button>
              )}
            </div>
          )}

          {visibleItems.length > 0 && (
            <>
              <div className={styles.grid}>
                {visibleItems.map((item) => {
                  const catName = item.categoryId ? categoryNameMap.get(item.categoryId) : undefined;
                  const isBusy = addingId === item.id;
                  return (
                    <article key={item.id} className={styles.card}>
                      <div className={styles.cardBody}>
                        <Link to={`/products/${item.id}`} aria-label={item.name}>
                          <ProductVisual sku={item.sku} name={item.name} categoryName={catName} />
                        </Link>
                        <h3 className={styles.cardTitle}>
                          <Link to={`/products/${item.id}`}>
                            <HighlightText
                              snippet={item.highlights?.name?.[0]}
                              fallback={item.name}
                            />
                          </Link>
                        </h3>
                        {(item.highlights?.description?.[0] || item.description) && (
                          <p className={styles.desc}>
                            <HighlightText
                              snippet={item.highlights?.description?.[0]}
                              fallback={item.description ?? ''}
                            />
                          </p>
                        )}
                      </div>

                      <div className={styles.cardFooter}>
                        <div className={styles.priceRow}>
                          <span className={styles.price}>
                            {formatMinorUnits(item.priceCents, item.currency)}
                          </span>
                          <span className={styles.availPill}>{item.status}</span>
                        </div>
                        <div className={styles.cardActions}>
                          <button
                            type="button"
                            className={styles.addBtn}
                            disabled={item.status !== 'ACTIVE' || isBusy}
                            onClick={() => quickAddMutation.mutate(item.id)}
                          >
                            {isBusy ? 'Adding...' : 'Add to Cart'}
                          </button>
                          <Link to={`/products/${item.id}`} className={styles.detailsLink}>
                            Details
                          </Link>
                        </div>
                      </div>
                    </article>
                  );
                })}
              </div>

              {searchQuery.data && (
                <Pagination
                  page={searchQuery.data.page}
                  totalPages={searchQuery.data.totalPages}
                  totalElements={searchQuery.data.totalElements}
                  hasPrevious={searchQuery.data.hasPrevious}
                  hasNext={searchQuery.data.hasNext}
                  onPageChange={(nextPage) => updateFilter('page', String(nextPage))}
                />
              )}
            </>
          )}
        </section>

        {/* 6. Engineering Lab Promotional Section */}
        <section className={styles.labPromo} aria-label="Engineering Lab showcase">
          <div>
            <h2>Explore the Distributed Systems Engineering Lab</h2>
            <p>
              Inspect FlashCart&apos;s interactive microservices architecture, run live idempotency
              and SSE Saga experiments, and review verified PostgreSQL locking benchmarks, k6 load
              tests, and Kubernetes self-healing drills.
            </p>
          </div>
          <Link to="/lab" className={styles.ctaPrimary}>
            Open Engineering Lab &rarr;
          </Link>
        </section>
      </div>

      {toastMsg && (
        <div className={styles.toast} role="status" aria-live="polite">
          <span>{toastMsg}</span>
          <Link to="/cart">View Cart &rarr;</Link>
        </div>
      )}
    </div>
  );
}
