package com.flashcart.order.tracking;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.order.api.error.OrderException;
import com.flashcart.order.domain.OrderStatus;
import com.flashcart.order.metrics.OrderMetrics;
import com.flashcart.order.saga.SagaStatus;
import com.flashcart.order.tracking.OrderTrackingDtos.CustomerStatusEvent;
import com.flashcart.order.tracking.OrderTrackingDtos.OrderStatusResponse;
import com.flashcart.order.tracking.OrderTrackingDtos.OrderTimelineResponse;
import com.flashcart.order.tracking.OrderTrackingDtos.SagaStateView;
import com.flashcart.order.tracking.OrderTrackingDtos.TimelineInboxEntry;
import com.flashcart.order.tracking.OrderTrackingDtos.TimelineOutboxEntry;
import com.flashcart.order.tracking.OrderTrackingDtos.TimelineStatusHistoryEntry;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.regex.Pattern;

@Service
public class OrderTrackingService {

    private static final Pattern USER_ID_PATTERN = Pattern.compile("^[a-zA-Z0-9._-]{1,64}$");

    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;
    private final OrderMetrics metrics;

    public OrderTrackingService(
            JdbcTemplate jdbcTemplate,
            ObjectMapper objectMapper,
            OrderMetrics metrics
    ) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
        this.metrics = metrics;
    }

    public record StatusLookupResult(OrderStatusResponse response, String etag, boolean notModified) {
    }

    /**
     * Loads customer-facing order status. Enforces user ownership BEFORE computing or comparing ETag
     * so unauthorized callers receive 404 and cannot probe order state via 304 Not Modified.
     */
    public StatusLookupResult getCustomerStatus(String rawUserId, UUID orderId, String ifNoneMatchHeader) {
        long startNanos = System.nanoTime();
        String userId = validateUserId(rawUserId);
        OrderRow order = findOrderOwnedBy(orderId, userId)
                .orElseThrow(() -> {
                    metrics.recordOperation("status", "not_found", System.nanoTime() - startNanos);
                    return new OrderException(
                            HttpStatus.NOT_FOUND,
                            "ORDER_NOT_FOUND",
                            "Order not found: " + orderId,
                            Map.of("orderId", orderId.toString())
                    );
                });

        SagaStateView saga = findSagaState(orderId).orElse(null);
        SagaStatus sagaStatus = saga != null ? SagaStatus.valueOf(saga.status()) : null;
        PublicOrderStatus currentPublicStatus = PublicOrderStatus.from(order.status(), sagaStatus);
        String message = PublicOrderStatus.customerMessage(order.status(), sagaStatus);

        List<TimelineStatusHistoryEntry> rawHistory = findStatusHistory(orderId);
        List<CustomerStatusEvent> customerHistory = projectCustomerHistory(rawHistory);

        OrderStatusResponse response = new OrderStatusResponse(
                order.id(),
                currentPublicStatus,
                message,
                order.updatedAt(),
                customerHistory
        );

        String etag = computeStrongEtag(response);
        boolean notModified = matchesIfNoneMatch(ifNoneMatchHeader, etag);
        metrics.recordOperation("status", notModified ? "not_modified" : "success", System.nanoTime() - startNanos);
        return new StatusLookupResult(response, etag, notModified);
    }

    public OrderTimelineResponse getAdminTimeline(UUID orderId) {
        long startNanos = System.nanoTime();
        OrderRow order = findOrderById(orderId)
                .orElseThrow(() -> {
                    metrics.recordOperation("timeline", "not_found", System.nanoTime() - startNanos);
                    return new OrderException(
                            HttpStatus.NOT_FOUND,
                            "ORDER_NOT_FOUND",
                            "Order not found: " + orderId,
                            Map.of("orderId", orderId.toString())
                    );
                });

        SagaStateView saga = findSagaState(orderId).orElse(null);
        SagaStatus sagaStatus = saga != null ? SagaStatus.valueOf(saga.status()) : null;
        PublicOrderStatus publicStatus = PublicOrderStatus.from(order.status(), sagaStatus);

        List<TimelineStatusHistoryEntry> history = findStatusHistory(orderId);
        List<TimelineInboxEntry> inbox = findProcessedReplies(orderId);
        List<TimelineOutboxEntry> outbox = findOutboxEvents(orderId);

        metrics.recordOperation("timeline", "success", System.nanoTime() - startNanos);
        return new OrderTimelineResponse(
                order.id(),
                order.userId(),
                order.status().name(),
                publicStatus,
                order.totalCents(),
                order.currency(),
                order.version(),
                order.createdAt(),
                order.updatedAt(),
                saga,
                history,
                inbox,
                outbox
        );
    }

    static List<CustomerStatusEvent> projectCustomerHistory(List<TimelineStatusHistoryEntry> rawHistory) {
        List<CustomerStatusEvent> projected = new ArrayList<>();
        PublicOrderStatus lastStatus = null;
        for (TimelineStatusHistoryEntry entry : rawHistory) {
            OrderStatus internal = OrderStatus.valueOf(entry.newStatus());
            PublicOrderStatus pub = PublicOrderStatus.from(internal, null);
            if (pub != lastStatus) {
                projected.add(new CustomerStatusEvent(pub, entry.createdAt()));
                lastStatus = pub;
            }
        }
        return projected;
    }

    String computeStrongEtag(OrderStatusResponse response) {
        try {
            byte[] json = objectMapper.writeValueAsBytes(response);
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            String hex = HexFormat.of().formatHex(digest.digest(json));
            return "\"" + hex + "\"";
        } catch (JsonProcessingException | NoSuchAlgorithmException ex) {
            throw new IllegalStateException("Failed to compute ETag for order status", ex);
        }
    }

    static boolean matchesIfNoneMatch(String ifNoneMatchHeader, String currentEtag) {
        if (ifNoneMatchHeader == null || ifNoneMatchHeader.isBlank()) {
            return false;
        }
        String normalizedCurrent = stripWeakPrefix(currentEtag.trim());
        for (String token : ifNoneMatchHeader.split(",")) {
            String candidate = token.trim();
            if ("*".equals(candidate)) {
                return true;
            }
            if (normalizedCurrent.equals(stripWeakPrefix(candidate))) {
                return true;
            }
        }
        return false;
    }

    private static String stripWeakPrefix(String etag) {
        if (etag.startsWith("W/") || etag.startsWith("w/")) {
            return etag.substring(2).trim();
        }
        return etag;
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

    private Optional<OrderRow> findOrderOwnedBy(UUID orderId, String userId) {
        List<OrderRow> rows = jdbcTemplate.query(
                "SELECT id, user_id, status, total_cents, currency, version, created_at, updated_at "
                        + "FROM orders WHERE id = ? AND user_id = ?",
                (rs, rowNum) -> mapOrderRow(rs),
                orderId,
                userId
        );
        return rows.stream().findFirst();
    }

    private Optional<OrderRow> findOrderById(UUID orderId) {
        List<OrderRow> rows = jdbcTemplate.query(
                "SELECT id, user_id, status, total_cents, currency, version, created_at, updated_at "
                        + "FROM orders WHERE id = ?",
                (rs, rowNum) -> mapOrderRow(rs),
                orderId
        );
        return rows.stream().findFirst();
    }

    private static OrderRow mapOrderRow(java.sql.ResultSet rs) throws java.sql.SQLException {
        return new OrderRow(
                rs.getObject("id", UUID.class),
                rs.getString("user_id"),
                OrderStatus.valueOf(rs.getString("status")),
                rs.getLong("total_cents"),
                rs.getString("currency"),
                rs.getLong("version"),
                rs.getTimestamp("created_at").toInstant(),
                rs.getTimestamp("updated_at").toInstant()
        );
    }

    private Optional<SagaStateView> findSagaState(UUID orderId) {
        List<SagaStateView> rows = jdbcTemplate.query(
                """
                SELECT status, current_step, expected_reply, expected_operation_key, correlation_id,
                       retry_count, max_retries, step_deadline_at, reservation_expires_at,
                       failure_reason, version, updated_at
                FROM saga_state
                WHERE order_id = ?
                """,
                (rs, rowNum) -> {
                    Timestamp deadline = rs.getTimestamp("step_deadline_at");
                    Timestamp resExp = rs.getTimestamp("reservation_expires_at");
                    return new SagaStateView(
                            rs.getString("status"),
                            rs.getString("current_step"),
                            rs.getString("expected_reply"),
                            rs.getString("expected_operation_key"),
                            rs.getObject("correlation_id", UUID.class),
                            rs.getInt("retry_count"),
                            rs.getInt("max_retries"),
                            deadline != null ? deadline.toInstant() : null,
                            resExp != null ? resExp.toInstant() : null,
                            rs.getString("failure_reason"),
                            rs.getLong("version"),
                            rs.getTimestamp("updated_at").toInstant()
                    );
                },
                orderId
        );
        return rows.stream().findFirst();
    }

    private List<TimelineStatusHistoryEntry> findStatusHistory(UUID orderId) {
        return jdbcTemplate.query(
                """
                SELECT id, previous_status, new_status, reason, changed_by, created_at
                FROM order_status_history
                WHERE order_id = ?
                ORDER BY created_at ASC, id ASC
                """,
                (rs, rowNum) -> new TimelineStatusHistoryEntry(
                        rs.getObject("id", UUID.class),
                        rs.getString("previous_status"),
                        rs.getString("new_status"),
                        rs.getString("reason"),
                        rs.getString("changed_by"),
                        rs.getTimestamp("created_at").toInstant()
                ),
                orderId
        );
    }

    private List<TimelineInboxEntry> findProcessedReplies(UUID orderId) {
        return jdbcTemplate.query(
                """
                SELECT message_id, message_type, correlation_id, processed_at
                FROM saga_inbox
                WHERE order_id = ?
                ORDER BY processed_at ASC, message_id ASC
                """,
                (rs, rowNum) -> new TimelineInboxEntry(
                        rs.getObject("message_id", UUID.class),
                        rs.getString("message_type"),
                        rs.getObject("correlation_id", UUID.class),
                        rs.getTimestamp("processed_at").toInstant()
                ),
                orderId
        );
    }

    private List<TimelineOutboxEntry> findOutboxEvents(UUID orderId) {
        return jdbcTemplate.query(
                """
                SELECT id, event_type, created_at, published_at
                FROM outbox_event
                WHERE aggregate_id = ?
                ORDER BY created_at ASC, id ASC
                """,
                (rs, rowNum) -> {
                    Timestamp published = rs.getTimestamp("published_at");
                    return new TimelineOutboxEntry(
                            rs.getObject("id", UUID.class),
                            rs.getString("event_type"),
                            rs.getTimestamp("created_at").toInstant(),
                            published != null ? published.toInstant() : null
                    );
                },
                orderId
        );
    }

    private record OrderRow(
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
}
