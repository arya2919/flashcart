package com.flashcart.order.repository;

import com.flashcart.order.domain.Order;
import com.flashcart.order.domain.Order.OrderLine;
import com.flashcart.order.domain.Order.StatusTransition;
import com.flashcart.order.domain.OrderStatus;
import com.flashcart.outbox.OutboxTraceContext;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public class OrderJdbcRepository {

    private static final RowMapper<OrderHeaderRow> ORDER_HEADER_MAPPER = (rs, rowNum) -> new OrderHeaderRow(
            rs.getObject("id", UUID.class),
            rs.getString("user_id"),
            OrderStatus.valueOf(rs.getString("status")),
            rs.getLong("total_cents"),
            rs.getString("currency"),
            rs.getLong("version"),
            rs.getTimestamp("created_at").toInstant(),
            rs.getTimestamp("updated_at").toInstant()
    );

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

    private static final RowMapper<IdempotencyRecord> IDEMPOTENCY_MAPPER = (rs, rowNum) -> new IdempotencyRecord(
            rs.getString("user_id"),
            rs.getString("idempotency_key"),
            rs.getString("request_fingerprint"),
            rs.getObject("order_id", UUID.class),
            rs.getTimestamp("created_at").toInstant(),
            rs.getTimestamp("expires_at").toInstant()
    );

    private final JdbcTemplate jdbcTemplate;
    private final OutboxTraceContext traceContext;

    public OrderJdbcRepository(
            JdbcTemplate jdbcTemplate,
            ObjectProvider<OutboxTraceContext> traceContextProvider
    ) {
        this.jdbcTemplate = jdbcTemplate;
        this.traceContext = traceContextProvider.getIfAvailable(OutboxTraceContext::noop);
    }

    public Optional<IdempotencyRecord> findIdempotency(String userId, String idempotencyKey) {
        List<IdempotencyRecord> rows = jdbcTemplate.query(
                "SELECT user_id, idempotency_key, request_fingerprint, order_id, created_at, expires_at "
                        + "FROM order_idempotency WHERE user_id = ? AND idempotency_key = ?",
                IDEMPOTENCY_MAPPER,
                userId,
                idempotencyKey
        );
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.getFirst());
    }

    public boolean claimIdempotency(
            String userId,
            String idempotencyKey,
            String fingerprint,
            Instant now,
            Instant expiresAt
    ) {
        int inserted = jdbcTemplate.update(
                "INSERT INTO order_idempotency (user_id, idempotency_key, request_fingerprint, order_id, created_at, expires_at) "
                        + "VALUES (?, ?, ?, NULL, ?, ?) ON CONFLICT (user_id, idempotency_key) DO NOTHING",
                userId,
                idempotencyKey,
                fingerprint,
                Timestamp.from(now),
                Timestamp.from(expiresAt)
        );
        return inserted == 1;
    }

    public void linkIdempotencyOrder(String userId, String idempotencyKey, UUID orderId) {
        int updated = jdbcTemplate.update(
                "UPDATE order_idempotency SET order_id = ? WHERE user_id = ? AND idempotency_key = ?",
                orderId,
                userId,
                idempotencyKey
        );
        if (updated != 1) {
            throw new IllegalStateException("Failed to link idempotency record to orderId=" + orderId);
        }
    }

    public void insertOrder(Order order) {
        jdbcTemplate.update(
                "INSERT INTO orders (id, user_id, status, total_cents, currency, version, created_at, updated_at) "
                        + "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                order.id(),
                order.userId(),
                order.status().name(),
                order.totalCents(),
                order.currency(),
                order.version(),
                Timestamp.from(order.createdAt()),
                Timestamp.from(order.updatedAt())
        );
    }

    public void insertOrderItems(UUID orderId, List<OrderLine> items) {
        for (OrderLine item : items) {
            jdbcTemplate.update(
                    "INSERT INTO order_item (id, order_id, product_id, sku, name_snapshot, unit_price_cents, quantity, line_total_cents) "
                            + "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    item.id(),
                    orderId,
                    item.productId(),
                    item.sku(),
                    item.nameSnapshot(),
                    item.unitPriceCents(),
                    item.quantity(),
                    item.lineTotalCents()
            );
        }
    }

    public long insertStatusHistory(StatusTransition entry) {
        Long seq = jdbcTemplate.queryForObject(
                "INSERT INTO order_status_history (id, order_id, previous_status, new_status, reason, changed_by, created_at) "
                        + "VALUES (?, ?, ?, ?, ?, ?, ?) RETURNING event_seq",
                Long.class,
                entry.id(),
                entry.orderId(),
                entry.previousStatus() == null ? null : entry.previousStatus().name(),
                entry.newStatus().name(),
                entry.reason(),
                entry.changedBy(),
                Timestamp.from(entry.createdAt())
        );
        return seq != null ? seq : 0L;
    }

    public void insertOutboxEvent(
            UUID eventId,
            String aggregateType,
            UUID aggregateId,
            String eventType,
            String payloadJson,
            Instant now
    ) {
        OutboxTraceContext.TraceHeaders traceHeaders = traceContext.captureCurrent();
        jdbcTemplate.update(
                "INSERT INTO outbox_event (id, aggregate_type, aggregate_id, event_type, payload, created_at, published_at, traceparent, tracestate) "
                        + "VALUES (?, ?, ?, ?, CAST(? AS jsonb), ?, NULL, ?, ?)",
                eventId,
                aggregateType,
                aggregateId,
                eventType,
                payloadJson,
                Timestamp.from(now),
                traceHeaders.traceparent(),
                traceHeaders.tracestate()
        );
    }

    public Optional<Order> findOrderByIdAndUser(UUID orderId, String userId) {
        List<OrderHeaderRow> headers = jdbcTemplate.query(
                "SELECT id, user_id, status, total_cents, currency, version, created_at, updated_at "
                        + "FROM orders WHERE id = ? AND user_id = ?",
                ORDER_HEADER_MAPPER,
                orderId,
                userId
        );
        if (headers.isEmpty()) {
            return Optional.empty();
        }
        OrderHeaderRow h = headers.getFirst();
        List<OrderLine> items = jdbcTemplate.query(
                "SELECT id, product_id, sku, name_snapshot, unit_price_cents, quantity, line_total_cents "
                        + "FROM order_item WHERE order_id = ? ORDER BY product_id ASC",
                ORDER_LINE_MAPPER,
                orderId
        );
        List<StatusTransition> history = jdbcTemplate.query(
                "SELECT id, order_id, previous_status, new_status, reason, changed_by, created_at "
                        + "FROM order_status_history WHERE order_id = ? ORDER BY created_at ASC, id ASC",
                HISTORY_MAPPER,
                orderId
        );
        return Optional.of(Order.reconstitute(
                h.id(), h.userId(), h.status(), h.totalCents(), h.currency(),
                h.version(), h.createdAt(), h.updatedAt(), items, history
        ));
    }

    public long countOrdersByUser(String userId) {
        Long count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM orders WHERE user_id = ?",
                Long.class,
                userId
        );
        return count != null ? count : 0L;
    }

    public List<OrderSummaryRow> findOrdersByUser(String userId, int limit, int offset) {
        return jdbcTemplate.query(
                "SELECT o.id, o.user_id, o.status, o.total_cents, o.currency, o.version, o.created_at, o.updated_at, "
                        + "(SELECT COUNT(*) FROM order_item oi WHERE oi.order_id = o.id) AS item_count "
                        + "FROM orders o "
                        + "WHERE o.user_id = ? "
                        + "ORDER BY o.created_at DESC, o.id DESC "
                        + "LIMIT ? OFFSET ?",
                (rs, rowNum) -> new OrderSummaryRow(
                        rs.getObject("id", UUID.class),
                        rs.getString("user_id"),
                        OrderStatus.valueOf(rs.getString("status")),
                        rs.getLong("total_cents"),
                        rs.getString("currency"),
                        rs.getLong("version"),
                        rs.getInt("item_count"),
                        rs.getTimestamp("created_at").toInstant(),
                        rs.getTimestamp("updated_at").toInstant()
                ),
                userId,
                limit,
                offset
        );
    }

    public record OrderHeaderRow(
            UUID id,
            String userId,
            OrderStatus status,
            long totalCents,
            String currency,
            long version,
            Instant createdAt,
            Instant updatedAt
    ) {
    }

    public record OrderSummaryRow(
            UUID id,
            String userId,
            OrderStatus status,
            long totalCents,
            String currency,
            long version,
            int itemCount,
            Instant createdAt,
            Instant updatedAt
    ) {
    }

    public record IdempotencyRecord(
            String userId,
            String idempotencyKey,
            String requestFingerprint,
            UUID orderId,
            Instant createdAt,
            Instant expiresAt
    ) {
    }
}
