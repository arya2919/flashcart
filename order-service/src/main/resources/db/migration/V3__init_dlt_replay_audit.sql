CREATE TABLE dlt_replay_audit (
    id                      UUID PRIMARY KEY,
    dlt_topic               VARCHAR(160) NOT NULL,
    actor                   VARCHAR(100) NOT NULL,
    reason                  VARCHAR(500),
    dry_run                 BOOLEAN NOT NULL,
    status                  VARCHAR(32) NOT NULL,
    partition_filter        INTEGER,
    from_offset             BIGINT,
    to_offset               BIGINT,
    max_records             INTEGER NOT NULL,
    rate_limit_per_second   INTEGER NOT NULL,
    selected_count          INTEGER NOT NULL DEFAULT 0,
    replayed_count          INTEGER NOT NULL DEFAULT 0,
    skipped_count           INTEGER NOT NULL DEFAULT 0,
    failed_count            INTEGER NOT NULL DEFAULT 0,
    started_at              TIMESTAMPTZ NOT NULL,
    completed_at            TIMESTAMPTZ,
    error_message           TEXT
);

CREATE UNIQUE INDEX uq_dlt_replay_active_topic
    ON dlt_replay_audit (dlt_topic)
    WHERE status = 'RUNNING';

CREATE INDEX idx_dlt_replay_audit_started_at
    ON dlt_replay_audit (started_at DESC);

CREATE TABLE dlt_replay_audit_item (
    id              UUID PRIMARY KEY,
    job_id          UUID NOT NULL REFERENCES dlt_replay_audit(id) ON DELETE CASCADE,
    dlt_topic       VARCHAR(160) NOT NULL,
    dlt_partition   INTEGER NOT NULL,
    dlt_offset      BIGINT NOT NULL,
    target_topic    VARCHAR(160),
    record_key      VARCHAR(255),
    message_id      VARCHAR(128),
    replay_count    INTEGER NOT NULL DEFAULT 0,
    outcome         VARCHAR(32) NOT NULL,
    detail          VARCHAR(500),
    processed_at    TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_dlt_replay_audit_item_job_id
    ON dlt_replay_audit_item (job_id, dlt_partition, dlt_offset);
