package com.flashcart.payment.saga;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public class PaymentSagaInboxRepository {

    public static final String STATUS_IN_PROGRESS = "IN_PROGRESS";
    public static final String STATUS_WAITING_RECONCILIATION = "WAITING_RECONCILIATION";
    public static final String STATUS_COMPLETED = "COMPLETED";

    private static final RowMapper<CommandInboxRow> ROW_MAPPER = (rs, rowNum) -> new CommandInboxRow(
            rs.getObject("message_id", UUID.class),
            rs.getObject("order_id", UUID.class),
            rs.getObject("correlation_id", UUID.class),
            rs.getString("message_type"),
            rs.getString("operation_key"),
            rs.getString("status"),
            rs.getObject("reply_event_id", UUID.class),
            rs.getString("reply_event_type"),
            rs.getString("reply_payload"),
            rs.getTimestamp("created_at").toInstant(),
            rs.getTimestamp("updated_at").toInstant()
    );

    private final JdbcTemplate jdbcTemplate;

    public PaymentSagaInboxRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public boolean claimInProgress(
            UUID messageId,
            UUID orderId,
            UUID correlationId,
            String messageType,
            String operationKey,
            Instant now
    ) {
        Timestamp ts = Timestamp.from(now);
        int inserted = jdbcTemplate.update(
                "INSERT INTO payment_command_inbox ("
                        + "message_id, order_id, correlation_id, message_type, operation_key, status, created_at, updated_at) "
                        + "VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (message_id) DO NOTHING",
                messageId, orderId, correlationId, messageType, operationKey, STATUS_IN_PROGRESS, ts, ts
        );
        return inserted == 1;
    }

    public Optional<CommandInboxRow> findByMessageId(UUID messageId) {
        List<CommandInboxRow> rows = jdbcTemplate.query(
                "SELECT message_id, order_id, correlation_id, message_type, operation_key, status, "
                        + "reply_event_id, reply_event_type, reply_payload::text AS reply_payload, created_at, updated_at "
                        + "FROM payment_command_inbox WHERE message_id = ?",
                ROW_MAPPER,
                messageId
        );
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.getFirst());
    }

    public Optional<CommandInboxRow> findWaitingByOrderAndType(UUID orderId, String messageType) {
        List<CommandInboxRow> rows = jdbcTemplate.query(
                "SELECT message_id, order_id, correlation_id, message_type, operation_key, status, "
                        + "reply_event_id, reply_event_type, reply_payload::text AS reply_payload, created_at, updated_at "
                        + "FROM payment_command_inbox "
                        + "WHERE order_id = ? AND message_type = ? AND status = ? "
                        + "ORDER BY created_at ASC LIMIT 1",
                ROW_MAPPER,
                orderId, messageType, STATUS_WAITING_RECONCILIATION
        );
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.getFirst());
    }

    public void markWaitingReconciliation(UUID messageId, Instant now) {
        jdbcTemplate.update(
                "UPDATE payment_command_inbox SET status = ?, updated_at = ? "
                        + "WHERE message_id = ? AND status <> ?",
                STATUS_WAITING_RECONCILIATION, Timestamp.from(now), messageId, STATUS_COMPLETED
        );
    }

    public boolean markCompletedIfNotAlready(
            UUID messageId,
            UUID replyEventId,
            String replyEventType,
            String replyPayloadJson,
            Instant now
    ) {
        int updated = jdbcTemplate.update(
                "UPDATE payment_command_inbox "
                        + "SET status = ?, reply_event_id = ?, reply_event_type = ?, reply_payload = CAST(? AS jsonb), updated_at = ? "
                        + "WHERE message_id = ? AND status <> ?",
                STATUS_COMPLETED, replyEventId, replyEventType, replyPayloadJson, Timestamp.from(now),
                messageId, STATUS_COMPLETED
        );
        return updated == 1;
    }

    public record CommandInboxRow(
            UUID messageId,
            UUID orderId,
            UUID correlationId,
            String messageType,
            String operationKey,
            String status,
            UUID replyEventId,
            String replyEventType,
            String replyPayload,
            Instant createdAt,
            Instant updatedAt
    ) {
    }
}
