import styles from './Pagination.module.css';

interface PaginationProps {
  page: number;
  totalPages: number;
  totalElements: number;
  hasPrevious: boolean;
  hasNext: boolean;
  onPageChange: (nextPage: number) => void;
}

export function Pagination({
  page,
  totalPages,
  totalElements,
  hasPrevious,
  hasNext,
  onPageChange,
}: PaginationProps) {
  if (totalPages <= 1) {
    return null;
  }

  return (
    <nav className={styles.nav} aria-label="Pagination">
      <button
        type="button"
        className={styles.btn}
        disabled={!hasPrevious}
        onClick={() => onPageChange(Math.max(0, page - 1))}
      >
        Previous
      </button>
      <span className={styles.info}>
        Page {page + 1} of {totalPages} ({totalElements} results)
      </span>
      <button
        type="button"
        className={styles.btn}
        disabled={!hasNext}
        onClick={() => onPageChange(page + 1)}
      >
        Next
      </button>
    </nav>
  );
}
