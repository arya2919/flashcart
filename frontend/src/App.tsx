import { useQuery, useQueryClient } from '@tanstack/react-query';
import { lazy, Suspense, useEffect, useState } from 'react';
import { Link, Route, Routes, useLocation } from 'react-router-dom';
import { getCart } from './api/cart';
import { getGatewaySession, setSignedSessionMode } from './api/session';
import { Footer } from './components/Footer';
import { getOrCreateDevUserId, resetDevUserId } from './lib/identity';
import { queryKeys } from './lib/queryKeys';
import { CartPage } from './pages/CartPage';
import { CheckoutPage } from './pages/CheckoutPage';
import { OrderTrackingPage } from './pages/OrderTrackingPage';
import { OrdersListPage } from './pages/OrdersListPage';
import { ProductDetailPage } from './pages/ProductDetailPage';
import { SearchPage } from './pages/SearchPage';
import styles from './App.module.css';

const LabLayout = lazy(() => import('./lab/components/LabLayout'));

export function App() {
  const queryClient = useQueryClient();
  const location = useLocation();
  const [devUserId, setDevUserId] = useState(() => getOrCreateDevUserId());
  const [settingsOpen, setSettingsOpen] = useState(false);

  const sessionQuery = useQuery({
    queryKey: ['gateway-session'],
    queryFn: ({ signal }) => getGatewaySession(signal),
    staleTime: 5 * 60_000,
    retry: 0,
  });

  const isSignedCookieSession = sessionQuery.data?.authMode === 'ANONYMOUS_SIGNED_COOKIE';
  const userId = isSignedCookieSession && sessionQuery.data?.userId
    ? sessionQuery.data.userId
    : devUserId;

  useEffect(() => {
    setSignedSessionMode(isSignedCookieSession);
  }, [isSignedCookieSession]);

  const inLab = location.pathname.startsWith('/lab');
  const isHome = location.pathname === '/';
  const isOrders = location.pathname.startsWith('/orders');
  const isCart = location.pathname === '/cart';

  const cartQuery = useQuery({
    queryKey: queryKeys.cart(userId),
    queryFn: ({ signal }) => getCart(signal),
    staleTime: 10_000,
  });

  const handleSwitchDevUser = () => {
    if (isSignedCookieSession) {
      return;
    }
    const nextUser = resetDevUserId();
    setDevUserId(nextUser);
    setSettingsOpen(false);
    queryClient.removeQueries({ queryKey: ['cart'] });
    queryClient.removeQueries({ queryKey: ['orders'] });
  };

  return (
    <div className={`${styles.shell} ${inLab ? styles.shellDark : ''}`}>
      <header className={`${styles.header} ${inLab ? styles.headerDark : ''}`}>
        <div className={styles.headerInner}>
          <Link to="/" className={styles.brand}>
            <svg width="26" height="26" viewBox="0 0 32 32" fill="none" aria-hidden="true">
              <rect width="32" height="32" rx="8" fill="#4F46E5" />
              <path d="M18 7L10 18h6l-2 7 8-11h-6l2-7z" fill="#FFFFFF" />
            </svg>
            <span>FlashCart</span>
          </Link>

          <nav className={styles.nav} aria-label="Primary navigation">
            <Link
              to="/"
              className={`${styles.navLink} ${isHome ? styles.navActive : ''}`}
              aria-current={isHome ? 'page' : undefined}
            >
              Store
            </Link>
            <Link
              to="/lab"
              className={`${styles.navLink} ${styles.labHighlight} ${inLab ? styles.navActive : ''}`}
              aria-current={inLab ? 'page' : undefined}
            >
              Engineering Lab
            </Link>
            <Link
              to="/orders"
              className={`${styles.navLink} ${isOrders ? styles.navActive : ''}`}
              aria-current={isOrders ? 'page' : undefined}
            >
              Orders
            </Link>
            <Link
              to="/cart"
              className={`${styles.navLink} ${isCart ? styles.navActive : ''}`}
              aria-current={isCart ? 'page' : undefined}
            >
              Cart
              {cartQuery.data && cartQuery.data.totalQuantity > 0 && (
                <span className={styles.cartBadge} aria-label="Cart item count">
                  {cartQuery.data.totalQuantity}
                </span>
              )}
            </Link>
          </nav>

          <div className={styles.settingsWrap}>
            <button
              type="button"
              className={styles.settingsBtn}
              aria-expanded={settingsOpen}
              aria-label="Developer identity settings"
              onClick={() => setSettingsOpen((prev) => !prev)}
            >
              <svg width="15" height="15" viewBox="0 0 24 24" fill="none" aria-hidden="true">
                <circle cx="12" cy="12" r="3" stroke="currentColor" strokeWidth="2" />
                <path
                  d="M19.4 15a1.65 1.65 0 0 0 .33 1.82l.06.06a2 2 0 1 1-2.83 2.83l-.06-.06a1.65 1.65 0 0 0-1.82-.33 1.65 1.65 0 0 0-1 1.51V21a2 2 0 1 1-4 0v-.09a1.65 1.65 0 0 0-1-1.51 1.65 1.65 0 0 0-1.82.33l-.06.06a2 2 0 1 1-2.83-2.83l.06-.06a1.65 1.65 0 0 0 .33-1.82 1.65 1.65 0 0 0-1.51-1H3a2 2 0 1 1 0-4h.09a1.65 1.65 0 0 0 1.51-1 1.65 1.65 0 0 0-.33-1.82l-.06-.06a2 2 0 1 1 2.83-2.83l.06.06a1.65 1.65 0 0 0 1.82.33H9a1.65 1.65 0 0 0 1-1.51V3a2 2 0 1 1 4 0v.09a1.65 1.65 0 0 0 1 1.51 1.65 1.65 0 0 0 1.82-.33l.06-.06a2 2 0 1 1 2.83 2.83l-.06.06a1.65 1.65 0 0 0-.33 1.82V9c.26.6.85 1 1.51 1H21a2 2 0 1 1 0 4h-.09a1.65 1.65 0 0 0-1.51 1z"
                  stroke="currentColor"
                  strokeWidth="1.8"
                />
              </svg>
              <span>{isSignedCookieSession ? 'Guest Session' : 'Dev ID'}</span>
            </button>

            {settingsOpen && (
              <div
                className={styles.settingsMenu}
                role="dialog"
                aria-label={isSignedCookieSession ? 'Server-issued guest session' : 'Development identity'}
              >
                <span className={styles.settingsLabel}>
                  {isSignedCookieSession ? 'Signed Anonymous Session' : 'Local Demo Identity'}
                </span>
                <code style={{ fontSize: '0.82rem', wordBreak: 'break-all' }}>{userId}</code>
                <p className={styles.settingsNote}>
                  {isSignedCookieSession
                    ? 'Issued by api-gateway via HttpOnly HMAC-signed cookie. Client X-User-Id headers are stripped.'
                    : 'Sent as X-User-Id in local dev only (fail-closed in public cloud).'}
                </p>
                {!isSignedCookieSession && (
                  <button type="button" className={styles.switchBtn} onClick={handleSwitchDevUser}>
                    Generate New Demo ID
                  </button>
                )}
              </div>
            )}
          </div>
        </div>
      </header>

      <main className={`${styles.main} ${isHome || inLab ? styles.mainFlush : ''}`}>
        <Routes>
          <Route path="/" element={<SearchPage userId={userId} />} />
          <Route path="/products/:id" element={<ProductDetailPage userId={userId} />} />
          <Route path="/cart" element={<CartPage userId={userId} />} />
          <Route path="/checkout" element={<CheckoutPage userId={userId} />} />
          <Route path="/orders" element={<OrdersListPage userId={userId} />} />
          <Route path="/orders/:id" element={<OrderTrackingPage userId={userId} />} />
          <Route
            path="/lab/*"
            element={
              <Suspense
                fallback={
                  <div style={{ padding: '3rem', textAlign: 'center' }} role="status">
                    Loading Engineering Lab...
                  </div>
                }
              >
                <LabLayout />
              </Suspense>
            }
          />
        </Routes>
      </main>

      <Footer dark={inLab} />
    </div>
  );
}
