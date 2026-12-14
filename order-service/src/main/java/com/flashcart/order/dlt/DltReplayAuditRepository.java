package com.flashcart.order.dlt;

import com.flashcart.order.dlt.DltReplayDtos.DltReplayItemResponse;
import com.flashcart.order.dlt.DltReplayDtos.DltReplayJobResponse;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public class DltReplayAuditRepository {

    private final JdbcTemplate jdbcTemplate;

    public DltReplayAuditRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public boolean tryCreateJob(
            UUID jobId,
            String dltTopic,
            String actor,
            String reason,
            boolean dryRun,
            String initialStatus,
            Integer partitionFilter,
            Long fromOffset,
            Long toOffset,
            int maxRecords,
            int rateLimitPerSecond,
            Instant startedAt
    ) {
        try {
            jdbcTemplate.update(
                    """
                    INSERT INTO dlt_replay_audit (
                        id, dlt_topic, actor, reason, dry_run, status,
                        partition_filter, from_offset, to_offset, max_records, rate_limit_per_second,
                        selected_count, replayed_count, skipped_count, failed_count, started_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, 0, 0, ?)
                    """,
                    jobId,
                    dltTopic,
                    actor,
                    reason,
                    dryRun,
                    initialStatus,
                    partitionFilter,
                    fromOffset,
                    toOffset,
                    maxRecords,
                    rateLimitPerSecond,
                    Timestamp.from(startedAt)
            );
            return true;
        } catch (DuplicateKeyException ex) {
            return false;
        }
    }

    public void insertItem(
            UUID itemId,
            UUID jobId,
            String dltTopic,
            int partition,
            long offset,
            String targetTopic,
            String recordKey,
            String messageId,
            int replayCount,
            String outcome,
            String detail,
            Instant processedAt
    ) {
        jdbcTemplate.update(
                """
                INSERT INTO dlt_replay_audit_item (
                    id, job_id, dlt_topic, dlt_partition, dlt_offset,
                    target_topic, record_key, message_id, replay_count,
                    outcome, detail, processed_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                itemId,
                jobId,
                dltTopic,
                partition,
                offset,
                targetTopic,
                truncate(recordKey, 255),
                truncate(messageId, 128),
                replayCount,
                outcome,
                truncate(detail, 500),
                Timestamp.from(processedAt)
        );
    }

    public void completeJob(
            UUID jobId,
            String status,
            int selectedCount,
            int replayedCount,
            int skippedCount,
            int failedCount,
            Instant completedAt,
            String errorMessage
    ) {
        jdbcTemplate.update(
                """
                UPDATE dlt_replay_audit
                SET status = ?,
                    selected_count = ?,
                    replayed_count = ?,
                    skipped_count = ?,
                    failed_count = ?,
                    completed_at = ?,
                    error_message = ?
                WHERE id = ?
                """,
                status,
                selectedCount,
                replayedCount,
                skippedCount,
                failedCount,
                Timestamp.from(completedAt),
                errorMessage,
                jobId
        );
    }

    public Optional<DltReplayJobResponse> findJob(UUID jobId) {
        List<DltReplayJobResponse> jobs = jdbcTemplate.query(
                "SELECT * FROM dlt_replay_audit WHERE id = ?",
                jobRowMapper(false),
                jobId
        );
        if (jobs.isEmpty()) {
            return Optional.empty();
        }
        DltReplayJobResponse header = jobs.getFirst();
        List<DltReplayItemResponse> items = findItemsByJobId(jobId);
        return Optional.of(new DltReplayJobResponse(
                header.jobId(),
                header.dltTopic(),
                header.actor(),
                header.reason(),
                header.dryRun(),
                header.status(),
                header.partitionFilter(),
                header.fromOffset(),
                header.toOffset(),
                header.maxRecords(),
                header.rateLimitPerSecond(),
                header.selectedCount(),
                header.replayedCount(),
                header.skippedCount(),
                header.failedCount(),
                header.startedAt(),
                header.completedAt(),
                header.errorMessage(),
                items
        ));
    }

    public List<DltReplayJobResponse> findRecentJobs(int limit) {
        return jdbcTemplate.query(
                "SELECT * FROM dlt_replay_audit ORDER BY started_at DESC LIMIT ?",
                jobRowMapper(true),
                limit
        );
    }

    public List<DltReplayItemResponse> findItemsByJobId(UUID jobId) {
        return jdbcTemplate.query(
                """
                SELECT id, dlt_topic, dlt_partition, dlt_offset, target_topic,
                       record_key, message_id, replay_count, outcome, detail, processed_at
                FROM dlt_replay_audit_item
                WHERE job_id = ?
                ORDER BY dlt_partition ASC, dlt_offset ASC
                """,
                (rs, rowNum) -> new DltReplayItemResponse(
                        rs.getObject("id", UUID.class),
                        rs.getString("dlt_topic"),
                        rs.getInt("dlt_partition"),
                        rs.getLong("dlt_offset"),
                        rs.getString("target_topic"),
                        rs.getString("record_key"),
                        rs.getString("message_id"),
                        rs.getInt("replay_count"),
                        rs.getString("outcome"),
                        rs.getString("detail"),
                        rs.getTimestamp("processed_at").toInstant()
                ),
                jobId
        );
    }

    private RowMapper<DltReplayJobResponse> jobRowMapper(boolean emptyItems) {
        return (rs, rowNum) -> {
            Timestamp completedTs = rs.getTimestamp("completed_at");
            return new DltReplayJobResponse(
                    rs.getObject("id", UUID.class),
                    rs.getString("dlt_topic"),
                    rs.getString("actor"),
                    rs.getString("reason"),
                    rs.getBoolean("dry_run"),
                    rs.getString("status"),
                    (Integer) rs.getObject("partition_filter"),
                    (Long) rs.getObject("from_offset"),
                    (Long) rs.getObject("to_offset"),
                    rs.getInt("max_records"),
                    rs.getInt("rate_limit_per_second"),
                    rs.getInt("selected_count"),
                    rs.getInt("replayed_count"),
                    rs.getInt("skipped_count"),
                    rs.getInt("failed_count"),
                    rs.getTimestamp("started_at").toInstant(),
                    completedTs != null ? completedTs.toInstant() : null,
                    rs.getString("error_message"),
                    emptyItems ? List.of() : List.of()
            );
        };
    }

    private static String truncate(String value, int maxLen) {
        if (value == null || value.length() <= maxLen) {
            return value;
        }
        return value.substring(0, maxLen);
    }
}
