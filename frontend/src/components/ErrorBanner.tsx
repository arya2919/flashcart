import { ApiError } from '../api/errors';
import styles from './ErrorBanner.module.css';

interface ErrorBannerProps {
  error: unknown;
  title?: string;
  onRetry?: () => void;
}

export function ErrorBanner({ error, title = 'Something went wrong', onRetry }: ErrorBannerProps) {
  const apiError = error instanceof ApiError ? error : null;
  const message =
    apiError?.detail ||
    apiError?.message ||
    (error instanceof Error ? error.message : 'Unexpected error occurred.');

  return (
    <div className={styles.banner} role="alert">
      <div className={styles.content}>
        <p className={styles.title}>{apiError?.title || title}</p>
        <p className={styles.detail}>{message}</p>
        {apiError?.requestId && (
          <span className={styles.meta}>
            Request ID: <code>{apiError.requestId}</code>
            {apiError.errorCode ? ` · Code: ${apiError.errorCode}` : ''}
          </span>
        )}
      </div>
      {onRetry && (
        <button type="button" className={styles.retryBtn} onClick={onRetry}>
          Retry
        </button>
      )}
    </div>
  );
}
