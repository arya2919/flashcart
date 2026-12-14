package com.flashcart.order.sse;

import com.flashcart.order.api.error.OrderException;
import com.flashcart.order.domain.OrderStatus;
import com.flashcart.order.saga.SagaStatus;
import com.flashcart.order.sse.OrderSseRegistry.SseSubscription;
import com.flashcart.order.tracking.PublicOrderStatus;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.regex.Pattern;

@Service
public class OrderSseService {

    private static final Pattern USER_ID_PATTERN = Pattern.compile("^[a-zA-Z0-9._-]{1,64}$");

    private final JdbcTemplate jdbcTemplate;
    private final OrderSseRegistry registry;

    public OrderSseService(JdbcTemplate jdbcTemplate, OrderSseRegistry registry) {
        this.jdbcTemplate = jdbcTemplate;
        this.registry = registry;
    }

    /**
     * Opens an SSE stream for customer-facing order status updates.
     *
     * <ol>
     *   <li>Validates X-User-Id and Last-Event-ID.</li>
     *   <li>Verifies order ownership (404 before reserving connection slots).</li>
     *   <li>Registers subscriber into OrderSseRegistry BEFORE querying PostgreSQL history.</li>
     *   <li>Replays committed rows with event_seq &gt; lastEventId and seamlessly hands off to live events.</li>
     * </ol>
     */
    public SseEmitter subscribe(String rawUserId, UUID orderId, String rawLastEventId) {
        String userId = validateUserId(rawUserId);
        long lastEventId = parseLastEventId(rawLastEventId);

        OrderOwnershipRow order = findOrderOwnedBy(orderId, userId)
                .orElseThrow(() -> new OrderException(
                        HttpStatus.NOT_FOUND,
                        "ORDER_NOT_FOUND",
                        "Order not found: " + orderId,
                        Map.of("orderId", orderId.toString())
                ));

        SseSubscription subscription = registry.register(userId, orderId, lastEventId);
        try {
            SagaStatus currentSagaStatus = findSagaStatus(orderId).orElse(null);
            PublicOrderStatus priorPublicStatus = lastEventId > 0
                    ? findLatestPublicStatusAtOrBefore(orderId, lastEventId, currentSagaStatus).orElse(null)
                    : null;

            List<OrderStatusSseEvent> historicalEvents = findHistoryAfter(orderId, lastEventId, currentSagaStatus);
            PublicOrderStatus currentPublicStatus = PublicOrderStatus.from(order.status(), currentSagaStatus);
            boolean alreadyTerminal = currentPublicStatus == PublicOrderStatus.Confirmed
                    || currentPublicStatus == PublicOrderStatus.Cancelled;

            registry.completeReplay(subscription, priorPublicStatus, historicalEvents, alreadyTerminal);
            return subscription.emitter();
        } catch (RuntimeException ex) {
            registry.unregister(subscription, "closed_error");
            throw ex;
        }
    }

    static long parseLastEventId(String rawLastEventId) {
        if (rawLastEventId == null || rawLastEventId.isBlank()) {
            return 0L;
        }
        String trimmed = rawLastEventId.trim();
        try {
            long parsed = Long.parseLong(trimmed);
            if (parsed < 0) {
                throw new OrderException(
                        HttpStatus.BAD_REQUEST,
                        "INVALID_LAST_EVENT_ID",
                        "Last-Event-ID must be a non-negative integer"
                );
            }
            return parsed;
        } catch (NumberFormatException ex) {
            throw new OrderException(
                    HttpStatus.BAD_REQUEST,
                    "INVALID_LAST_EVENT_ID",
                    "Last-Event-ID must be a non-negative integer"
            );
        }
    }

    private String validateUserId(String rawUserId) {
        if (rawUserId == null || rawUserId.isBlank()) {
            throw new OrderException(HttpStatus.BAD_REQUEST, "MISSING_USER_ID", "X-User-Id header is required");
        }
        String trimmed = rawUserId.trim();
        if (!USER_ID_PATTERN.matcher(trimmed).matches()) {
            throw new OrderException(HttpStatus.BAD_REQUEST, "INVALID_USER_ID", "X-User-Id format is invalid");
        }
        return trimmed;
    }

    private Optional<OrderOwnershipRow> findOrderOwnedBy(UUID orderId, String userId) {
        List<OrderOwnershipRow> rows = jdbcTemplate.query(
                "SELECT id, status FROM orders WHERE id = ? AND user_id = ?",
                (rs, rowNum) -> new OrderOwnershipRow(
                        rs.getObject("id", UUID.class),
                        OrderStatus.valueOf(rs.getString("status"))
                ),
                orderId,
                userId
        );
        return rows.stream().findFirst();
    }

    private Optional<SagaStatus> findSagaStatus(UUID orderId) {
        List<SagaStatus> rows = jdbcTemplate.query(
                "SELECT status FROM saga_state WHERE order_id = ?",
                (rs, rowNum) -> SagaStatus.valueOf(rs.getString("status")),
                orderId
        );
        return rows.stream().findFirst();
    }

    private Optional<PublicOrderStatus> findLatestPublicStatusAtOrBefore(
            UUID orderId,
            long lastEventId,
            SagaStatus currentSagaStatus
    ) {
        List<PublicOrderStatus> rows = jdbcTemplate.query(
                """
                SELECT new_status
                FROM order_status_history
                WHERE order_id = ? AND event_seq <= ?
                ORDER BY event_seq DESC
                LIMIT 1
                """,
                (rs, rowNum) -> {
                    OrderStatus status = OrderStatus.valueOf(rs.getString("new_status"));
                    return PublicOrderStatus.from(status, currentSagaStatus);
                },
                orderId,
                lastEventId
        );
        return rows.stream().findFirst();
    }

    private List<OrderStatusSseEvent> findHistoryAfter(
            UUID orderId,
            long lastEventId,
            SagaStatus currentSagaStatus
    ) {
        return jdbcTemplate.query(
                """
                SELECT event_seq, new_status, created_at
                FROM order_status_history
                WHERE order_id = ? AND event_seq > ?
                ORDER BY event_seq ASC
                """,
                (rs, rowNum) -> {
                    long seq = rs.getLong("event_seq");
                    OrderStatus internal = OrderStatus.valueOf(rs.getString("new_status"));
                    Instant createdAt = rs.getTimestamp("created_at").toInstant();
                    PublicOrderStatus pub = PublicOrderStatus.from(internal, currentSagaStatus);
                    String message = PublicOrderStatus.customerMessage(internal, currentSagaStatus);
                    return new OrderStatusSseEvent(orderId, seq, pub, message, createdAt);
                },
                orderId,
                lastEventId
        );
    }

    private record OrderOwnershipRow(UUID id, OrderStatus status) {
    }
}
