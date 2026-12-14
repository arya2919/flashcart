package com.flashcart.order.saga;

import com.flashcart.order.domain.Order;
import com.flashcart.order.domain.Order.OrderLine;
import com.flashcart.order.domain.Order.StatusTransition;
import com.flashcart.order.domain.OrderStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public class OrderSagaRepository {

    private static final RowMapper<SagaStateRow> SAGA_MAPPER = (rs, rowNum) -> {
        Timestamp stepDeadline = rs.getTimestamp("step_deadline_at");
        Timestamp resExpires = rs.getTimestamp("reservation_expires_at");
        return new SagaStateRow(
                rs.getObject("order_id", UUID.class),
                SagaStep.valueOf(rs.getString("current_step")),
                SagaStatus.valueOf(rs.getString("status")),
                rs.getString("expected_reply"),
                rs.getString("expected_operation_key"),
                rs.getObject("correlation_id", UUID.class),
                rs.getObject("last_command_id", UUID.class),
                rs.getInt("retry_count"),
                rs.getInt("max_retries"),
                stepDeadline == null ? null : stepDeadline.toInstant(),
                resExpires == null ? null : resExpires.toInstant(),
                rs.getString("failure_reason"),
                rs.getLong("version"),
                rs.getTimestamp("created_at").toInstant(),
                rs.getTimestamp("updated_at").toInstant()
        );
    };

    private static final RowMapper<OrderLine> ORDER_LINE_MAPPER = (rs, rowNum) -> new OrderLine(
            rs.getObject("id", UUID.class),
            rs.getObject("product_id", UUID.class),
            rs.getString("sku"),
            rs.getString("name_snapshot"),
            rs.getLong("unit_price_cents"),
            rs.getInt("quantity"),
            rs.getLong("line_total_cents")
    );

    private static final RowMapper<StatusTransition> HISTORY_MAPPER = (rs, rowNum) -> {
        String prev = rs.getString("previous_status");
        return new StatusTransition(
                rs.getObject("id", UUID.class),
                rs.getObject("order_id", UUID.class),
                prev == null ? null : OrderStatus.valueOf(prev),
                OrderStatus.valueOf(rs.getString("new_status")),
                rs.getString("reason"),
                rs.getString("changed_by"),
                rs.getTimestamp("created_at").toInstant()
        );
    };

    private final JdbcTemplate jdbcTemplate;

    public OrderSagaRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public void insertSagaState(SagaStateRow row) {
        jdbcTemplate.update(
                "INSERT INTO saga_state ("
                        + "order_id, current_step, status, expected_reply, expected_operation_key, "
                        + "correlation_id, last_command_id, retry_count, max_retries, step_deadline_at, "
                        + "reservation_expires_at, failure_reason, version, created_at, updated_at) "
                        + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                row.orderId(),
                row.currentStep().name(),
                row.status().name(),
                row.expectedReply(),
                row.expectedOperationKey(),
                row.correlationId(),
                row.lastCommandId(),
                row.retryCount(),
                row.maxRetries(),
                row.stepDeadlineAt() == null ? null : Timestamp.from(row.stepDeadlineAt()),
                row.reservationExpiresAt() == null ? null : Timestamp.from(row.reservationExpiresAt()),
                row.failureReason(),
                row.version(),
                Timestamp.from(row.createdAt()),
                Timestamp.from(row.updatedAt())
        );
    }

    public Optional<SagaStateRow> lockSagaStateForUpdate(UUID orderId) {
        List<SagaStateRow> rows = jdbcTemplate.query(
                "SELECT order_id, current_step, status, expected_reply, expected_operation_key, "
                        + "correlation_id, last_command_id, retry_count, max_retries, step_deadline_at, "
                        + "reservation_expires_at, failure_reason, version, created_at, updated_at "
                        + "FROM saga_state WHERE order_id = ? FOR UPDATE",
                SAGA_MAPPER,
                orderId
        );
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.getFirst());
    }

    public List<SagaStateRow> lockTimedOutSagasSkipLocked(Instant now, int batchSize) {
        return jdbcTemplate.query(
                "SELECT order_id, current_step, status, expected_reply, expected_operation_key, "
                        + "correlation_id, last_command_id, retry_count, max_retries, step_deadline_at, "
                        + "reservation_expires_at, failure_reason, version, created_at, updated_at "
                        + "FROM saga_state "
                        + "WHERE status NOT IN ('COMPLETED', 'FAILED', 'MANUAL_INTERVENTION') "
                        + "  AND step_deadline_at IS NOT NULL "
                        + "  AND step_deadline_at <= ? "
                        + "ORDER BY step_deadline_at ASC, order_id ASC "
                        + "LIMIT ? "
                        + "FOR UPDATE SKIP LOCKED",
                SAGA_MAPPER,
                Timestamp.from(now),
                batchSize
        );
    }

    public void updateSagaState(
            UUID orderId,
            long expectedVersion,
            SagaStep currentStep,
            SagaStatus status,
            String expectedReply,
            String expectedOperationKey,
            UUID lastCommandId,
            int retryCount,
            Instant stepDeadlineAt,
            Instant reservationExpiresAt,
            String failureReason,
            Instant now
    ) {
        int updated = jdbcTemplate.update(
                "UPDATE saga_state SET current_step = ?, status = ?, expected_reply = ?, "
                        + "expected_operation_key = ?, last_command_id = ?, retry_count = ?, "
                        + "step_deadline_at = ?, reservation_expires_at = COALESCE(?, reservation_expires_at), "
                        + "failure_reason = COALESCE(?, failure_reason), version = version + 1, updated_at = ? "
                        + "WHERE order_id = ? AND version = ?",
                currentStep.name(),
                status.name(),
                expectedReply,
                expectedOperationKey,
                lastCommandId,
                retryCount,
                stepDeadlineAt == null ? null : Timestamp.from(stepDeadlineAt),
                reservationExpiresAt == null ? null : Timestamp.from(reservationExpiresAt),
                failureReason,
                Timestamp.from(now),
                orderId,
                expectedVersion
        );
        if (updated != 1) {
            throw new IllegalStateException("Optimistic lock conflict updating saga_state for orderId=" + orderId);
        }
    }

    public boolean claimInbox(UUID messageId, UUID orderId, String messageType, UUID correlationId, Instant now) {
        int inserted = jdbcTemplate.update(
                "INSERT INTO saga_inbox (message_id, order_id, message_type, correlation_id, processed_at) "
                        + "VALUES (?, ?, ?, ?, ?) ON CONFLICT (message_id) DO NOTHING",
                messageId, orderId, messageType, correlationId, Timestamp.from(now)
        );
        return inserted == 1;
    }

    public Optional<Order> findOrderById(UUID orderId) {
        List<Order> orders = jdbcTemplate.query(
                "SELECT id, user_id, status, total_cents, currency, version, created_at, updated_at "
                        + "FROM orders WHERE id = ?",
                (rs, rowNum) -> {
                    UUID id = rs.getObject("id", UUID.class);
                    List<OrderLine> items = jdbcTemplate.query(
                            "SELECT id, product_id, sku, name_snapshot, unit_price_cents, quantity, line_total_cents "
                                    + "FROM order_item WHERE order_id = ? ORDER BY product_id ASC",
                            ORDER_LINE_MAPPER,
                            id
                    );
                    List<StatusTransition> history = jdbcTemplate.query(
                            "SELECT id, order_id, previous_status, new_status, reason, changed_by, created_at "
                                    + "FROM order_status_history WHERE order_id = ? ORDER BY created_at ASC, id ASC",
                            HISTORY_MAPPER,
                            id
                    );
                    return Order.reconstitute(
                            id,
                            rs.getString("user_id"),
                            OrderStatus.valueOf(rs.getString("status")),
                            rs.getLong("total_cents"),
                            rs.getString("currency"),
                            rs.getLong("version"),
                            rs.getTimestamp("created_at").toInstant(),
                            rs.getTimestamp("updated_at").toInstant(),
                            items,
                            history
                    );
                },
                orderId
        );
        return orders.isEmpty() ? Optional.empty() : Optional.of(orders.getFirst());
    }

    public void updateOrderStatus(UUID orderId, long expectedVersion, OrderStatus newStatus, Instant now) {
        int updated = jdbcTemplate.update(
                "UPDATE orders SET status = ?, version = version + 1, updated_at = ? "
                        + "WHERE id = ? AND version = ?",
                newStatus.name(),
                Timestamp.from(now),
                orderId,
                expectedVersion
        );
        if (updated != 1) {
            throw new IllegalStateException("Optimistic lock conflict updating orders for orderId=" + orderId);
        }
    }

    public record SagaStateRow(
            UUID orderId,
            SagaStep currentStep,
            SagaStatus status,
            String expectedReply,
            String expectedOperationKey,
            UUID correlationId,
            UUID lastCommandId,
            int retryCount,
            int maxRetries,
            Instant stepDeadlineAt,
            Instant reservationExpiresAt,
            String failureReason,
            long version,
            Instant createdAt,
            Instant updatedAt
    ) {
    }
}
