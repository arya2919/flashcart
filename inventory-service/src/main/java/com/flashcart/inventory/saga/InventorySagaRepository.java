package com.flashcart.inventory.saga;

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
public class InventorySagaRepository {

    private static final RowMapper<ProcessedMessageRow> ROW_MAPPER = (rs, rowNum) -> new ProcessedMessageRow(
            rs.getObject("message_id", UUID.class),
            rs.getObject("order_id", UUID.class),
            rs.getString("message_type"),
            rs.getString("operation_key"),
            rs.getObject("reply_event_id", UUID.class),
            rs.getString("reply_event_type"),
            rs.getString("reply_payload"),
            rs.getTimestamp("processed_at").toInstant()
    );

    private final JdbcTemplate jdbcTemplate;
    private final OutboxTraceContext traceContext;

    public InventorySagaRepository(
            JdbcTemplate jdbcTemplate,
            ObjectProvider<OutboxTraceContext> traceContextProvider
    ) {
        this.jdbcTemplate = jdbcTemplate;
        this.traceContext = traceContextProvider.getIfAvailable(OutboxTraceContext::noop);
    }

    public boolean claimMessage(
            UUID messageId,
            UUID orderId,
            String messageType,
            String operationKey,
            Instant now
    ) {
        int inserted = jdbcTemplate.update(
                "INSERT INTO processed_message (message_id, order_id, message_type, operation_key, processed_at) "
                        + "VALUES (?, ?, ?, ?, ?) ON CONFLICT (message_id) DO NOTHING",
                messageId, orderId, messageType, operationKey, Timestamp.from(now)
        );
        return inserted == 1;
    }

    public void saveCompletedReply(
            UUID messageId,
            UUID replyEventId,
            String replyEventType,
            String replyPayloadJson
    ) {
        jdbcTemplate.update(
                "UPDATE processed_message SET reply_event_id = ?, reply_event_type = ?, reply_payload = CAST(? AS jsonb) "
                        + "WHERE message_id = ?",
                replyEventId, replyEventType, replyPayloadJson, messageId
        );
    }

    public Optional<ProcessedMessageRow> findProcessedMessage(UUID messageId) {
        List<ProcessedMessageRow> rows = jdbcTemplate.query(
                "SELECT message_id, order_id, message_type, operation_key, reply_event_id, "
                        + "reply_event_type, reply_payload::text AS reply_payload, processed_at "
                        + "FROM processed_message WHERE message_id = ?",
                ROW_MAPPER,
                messageId
        );
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.getFirst());
    }

    public void insertOutboxEvent(
            UUID outboxId,
            UUID orderId,
            String eventType,
            String payloadJson,
            Instant now
    ) {
        OutboxTraceContext.TraceHeaders traceHeaders = traceContext.captureCurrent();
        jdbcTemplate.update(
                "INSERT INTO outbox_event (id, aggregate_type, aggregate_id, event_type, payload, created_at, published_at, traceparent, tracestate) "
                        + "VALUES (?, 'Inventory', ?, ?, CAST(? AS jsonb), ?, NULL, ?, ?)",
                outboxId, orderId, eventType, payloadJson, Timestamp.from(now),
                traceHeaders.traceparent(), traceHeaders.tracestate()
        );
    }

    public record ProcessedMessageRow(
            UUID messageId,
            UUID orderId,
            String messageType,
            String operationKey,
            UUID replyEventId,
            String replyEventType,
            String replyPayload,
            Instant processedAt
    ) {
    }
}
