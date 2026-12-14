package com.flashcart.inventory.benchmark;

import com.flashcart.inventory.domain.ReservationStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.Timestamp;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Test/benchmark-only implementations of alternative locking strategies (Pessimistic FOR UPDATE
 * and Optimistic version-checked CAS with bounded retries). Kept strictly in test scope so
 * production code remains committed to the approved Conditional UPDATE strategy.
 */
final class TestLockingStrategies {

    static final int MAX_OPTIMISTIC_RETRIES = 10;

    private final JdbcTemplate jdbcTemplate;
    private final TransactionTemplate transactionTemplate;

    TestLockingStrategies(JdbcTemplate jdbcTemplate, PlatformTransactionManager transactionManager) {
        this.jdbcTemplate = jdbcTemplate;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
    }

    StrategyOutcome reservePessimistic(UUID orderId, String idempotencyKey, String sku, int quantity) {
        long startNanos = System.nanoTime();
        try {
            OutcomeStatus status = transactionTemplate.execute(tx -> {
                Instant now = Instant.now();
                Timestamp tsNow = Timestamp.from(now);

                int claimed = jdbcTemplate.update(
                        "INSERT INTO reservation_order (order_id, idempotency_key, request_fingerprint, created_at) "
                                + "VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING",
                        orderId, idempotencyKey, orderId + "|" + sku + ":" + quantity, tsNow
                );
                if (claimed != 1) {
                    tx.setRollbackOnly();
                    return OutcomeStatus.ERROR;
                }

                StockRow row = jdbcTemplate.queryForObject(
                        "SELECT on_hand, reserved, version FROM stock_item WHERE sku = ? FOR UPDATE",
                        (rs, rowNum) -> new StockRow(rs.getInt("on_hand"), rs.getInt("reserved"), rs.getLong("version")),
                        sku
                );
                if (row == null || row.onHand() - row.reserved() < quantity) {
                    tx.setRollbackOnly();
                    return OutcomeStatus.OUT_OF_STOCK;
                }

                jdbcTemplate.update(
                        "UPDATE stock_item SET reserved = reserved + ?, version = version + 1, updated_at = ? "
                                + "WHERE sku = ?",
                        quantity, tsNow, sku
                );
                jdbcTemplate.update(
                        "INSERT INTO reservation (id, order_id, sku, quantity, status, expires_at, created_at, updated_at) "
                                + "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                        UUID.randomUUID(),
                        orderId,
                        sku,
                        quantity,
                        ReservationStatus.HELD.name(),
                        Timestamp.from(now.plus(15, ChronoUnit.MINUTES)),
                        tsNow,
                        tsNow
                );
                return OutcomeStatus.SUCCESS;
            });
            return new StrategyOutcome(
                    status == null ? OutcomeStatus.ERROR : status,
                    0,
                    System.nanoTime() - startNanos,
                    null
            );
        } catch (Throwable t) {
            return new StrategyOutcome(
                    OutcomeStatus.ERROR,
                    0,
                    System.nanoTime() - startNanos,
                    t.getClass().getSimpleName() + ": " + t.getMessage()
            );
        }
    }

    StrategyOutcome reserveOptimistic(UUID orderId, String idempotencyKey, String sku, int quantity) {
        long startNanos = System.nanoTime();
        int retries = 0;

        try {
            while (true) {
                AttemptResult attempt = transactionTemplate.execute(tx -> {
                    Instant now = Instant.now();
                    Timestamp tsNow = Timestamp.from(now);

                    int claimed = jdbcTemplate.update(
                            "INSERT INTO reservation_order (order_id, idempotency_key, request_fingerprint, created_at) "
                                    + "VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING",
                            orderId, idempotencyKey, orderId + "|" + sku + ":" + quantity, tsNow
                    );
                    if (claimed != 1) {
                        tx.setRollbackOnly();
                        return AttemptResult.ERROR;
                    }

                    StockRow row = jdbcTemplate.queryForObject(
                            "SELECT on_hand, reserved, version FROM stock_item WHERE sku = ?",
                            (rs, rowNum) -> new StockRow(rs.getInt("on_hand"), rs.getInt("reserved"), rs.getLong("version")),
                            sku
                    );
                    if (row == null || row.onHand() - row.reserved() < quantity) {
                        tx.setRollbackOnly();
                        return AttemptResult.OUT_OF_STOCK;
                    }

                    int updated = jdbcTemplate.update(
                            "UPDATE stock_item SET reserved = reserved + ?, version = version + 1, updated_at = ? "
                                    + "WHERE sku = ? AND version = ?",
                            quantity, tsNow, sku, row.version()
                    );
                    if (updated == 0) {
                        tx.setRollbackOnly();
                        return AttemptResult.VERSION_CONFLICT;
                    }

                    jdbcTemplate.update(
                            "INSERT INTO reservation (id, order_id, sku, quantity, status, expires_at, created_at, updated_at) "
                                    + "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                            UUID.randomUUID(),
                            orderId,
                            sku,
                            quantity,
                            ReservationStatus.HELD.name(),
                            Timestamp.from(now.plus(15, ChronoUnit.MINUTES)),
                            tsNow,
                            tsNow
                    );
                    return AttemptResult.SUCCESS;
                });

                if (attempt == AttemptResult.SUCCESS) {
                    return new StrategyOutcome(OutcomeStatus.SUCCESS, retries, System.nanoTime() - startNanos, null);
                }
                if (attempt == AttemptResult.OUT_OF_STOCK) {
                    return new StrategyOutcome(OutcomeStatus.OUT_OF_STOCK, retries, System.nanoTime() - startNanos, null);
                }
                if (attempt == AttemptResult.VERSION_CONFLICT) {
                    if (retries >= MAX_OPTIMISTIC_RETRIES) {
                        return new StrategyOutcome(
                                OutcomeStatus.RETRY_EXHAUSTED,
                                retries,
                                System.nanoTime() - startNanos,
                                null
                        );
                    }
                    retries++;
                    Thread.sleep(ThreadLocalRandom.current().nextInt(1, 6));
                    continue;
                }
                return new StrategyOutcome(OutcomeStatus.ERROR, retries, System.nanoTime() - startNanos, "Unexpected attempt result");
            }
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            return new StrategyOutcome(OutcomeStatus.ERROR, retries, System.nanoTime() - startNanos, "Interrupted");
        } catch (Throwable t) {
            return new StrategyOutcome(
                    OutcomeStatus.ERROR,
                    retries,
                    System.nanoTime() - startNanos,
                    t.getClass().getSimpleName() + ": " + t.getMessage()
            );
        }
    }

    enum OutcomeStatus {
        SUCCESS,
        OUT_OF_STOCK,
        RETRY_EXHAUSTED,
        ERROR
    }

    private enum AttemptResult {
        SUCCESS,
        OUT_OF_STOCK,
        VERSION_CONFLICT,
        ERROR
    }

    private record StockRow(int onHand, int reserved, long version) {
    }

    record StrategyOutcome(OutcomeStatus status, int retries, long latencyNanos, String errorDetail) {
    }
}
