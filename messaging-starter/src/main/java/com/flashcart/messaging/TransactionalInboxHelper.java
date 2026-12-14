package com.flashcart.messaging;

import org.springframework.jdbc.core.JdbcTemplate;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;

/**
 * Reusable transactional inbox helper for consumers that deduplicate Kafka messages
 * inside their local PostgreSQL transaction using an inbox table with a {@code message_id} primary key.
 *
 * <p>Services with specialized state machines (e.g., {@code payment-service} split transactions
 * or {@code search-service} Elasticsearch external versioning) remain free to use their own
 * domain-specific idempotency mechanisms.</p>
 */
public class TransactionalInboxHelper {

    private final JdbcTemplate jdbcTemplate;

    public TransactionalInboxHelper(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    /**
     * Attempts to record a processed message ID inside the caller's active transaction.
     *
     * @return {@code true} if this call newly claimed the {@code messageId}; {@code false} if already present.
     */
    public boolean tryClaimMessage(
            String tableName,
            UUID messageId,
            UUID aggregateId,
            String messageType,
            Instant processedAt
    ) {
        validateIdentifier(tableName);
        int inserted = jdbcTemplate.update(
                "INSERT INTO " + tableName + " (message_id, order_id, message_type, processed_at) "
                        + "VALUES (?, ?, ?, ?) ON CONFLICT (message_id) DO NOTHING",
                messageId,
                aggregateId,
                messageType,
                Timestamp.from(processedAt)
        );
        return inserted == 1;
    }

    private static void validateIdentifier(String identifier) {
        if (identifier == null || !identifier.matches("[a-zA-Z_][a-zA-Z0-9_]*")) {
            throw new IllegalArgumentException("Invalid SQL table identifier: " + identifier);
        }
    }
}
