package com.flashcart.outbox;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public class JdbcOutboxStore implements OutboxStore {

    private static final RowMapper<OutboxRecord> ROW_MAPPER = (rs, rowNum) -> new OutboxRecord(
            rs.getObject("id", UUID.class),
            rs.getString("aggregate_type"),
            rs.getObject("aggregate_id", UUID.class),
            rs.getString("event_type"),
            rs.getString("payload"),
            rs.getTimestamp("created_at").toInstant(),
            rs.getString("traceparent"),
            rs.getString("tracestate")
    );

    private final JdbcTemplate jdbcTemplate;

    public JdbcOutboxStore(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Override
    public List<OutboxRecord> claimUnpublishedBatch(int batchSize) {
        return jdbcTemplate.query(
                "SELECT id, aggregate_type, aggregate_id, event_type, payload::text AS payload, created_at, "
                        + "traceparent, tracestate "
                        + "FROM outbox_event "
                        + "WHERE published_at IS NULL "
                        + "ORDER BY created_at ASC, id ASC "
                        + "LIMIT ? "
                        + "FOR UPDATE SKIP LOCKED",
                ROW_MAPPER,
                batchSize
        );
    }

    @Override
    public void markPublished(UUID eventId, Instant publishedAt) {
        jdbcTemplate.update(
                "UPDATE outbox_event SET published_at = ? WHERE id = ? AND published_at IS NULL",
                Timestamp.from(publishedAt),
                eventId
        );
    }

    @Override
    public long countPending() {
        Long count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_event WHERE published_at IS NULL",
                Long.class
        );
        return count != null ? count : 0L;
    }

    @Override
    public Optional<Instant> findOldestPendingCreatedAt() {
        Timestamp ts = jdbcTemplate.queryForObject(
                "SELECT MIN(created_at) FROM outbox_event WHERE published_at IS NULL",
                Timestamp.class
        );
        return ts == null ? Optional.empty() : Optional.of(ts.toInstant());
    }
}
