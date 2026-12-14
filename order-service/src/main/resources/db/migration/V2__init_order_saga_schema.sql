CREATE TABLE saga_state (
    order_id               UUID         PRIMARY KEY REFERENCES orders (id),
    current_step           VARCHAR(48)  NOT NULL,
    status                 VARCHAR(32)  NOT NULL,
    expected_reply         VARCHAR(64)  NULL,
    expected_operation_key VARCHAR(128) NULL,
    correlation_id         UUID         NOT NULL,
    last_command_id        UUID         NULL,
    retry_count            INTEGER      NOT NULL DEFAULT 0,
    max_retries            INTEGER      NOT NULL DEFAULT 3,
    step_deadline_at       TIMESTAMPTZ  NULL,
    reservation_expires_at TIMESTAMPTZ  NULL,
    failure_reason         VARCHAR(255) NULL,
    version                BIGINT       NOT NULL DEFAULT 0,
    created_at             TIMESTAMPTZ  NOT NULL,
    updated_at             TIMESTAMPTZ  NOT NULL,

    CONSTRAINT chk_saga_step_valid CHECK (
        current_step IN (
            'RESERVE_INVENTORY',
            'CHARGE_PAYMENT',
            'CONFIRM_INVENTORY',
            'RELEASE_INVENTORY',
            'REFUND_PAYMENT',
            'COMPLETED',
            'COMPENSATED',
            'MANUAL_INTERVENTION'
        )
    ),
    CONSTRAINT chk_saga_status_valid CHECK (
        status IN (
            'WAITING_INVENTORY_RESERVE',
            'WAITING_PAYMENT',
            'WAITING_INVENTORY_CONFIRM',
            'COMPENSATING_INVENTORY',
            'COMPENSATING_PAYMENT',
            'COMPLETED',
            'FAILED',
            'MANUAL_INTERVENTION'
        )
    ),
    CONSTRAINT chk_saga_retry_non_negative CHECK (retry_count >= 0),
    CONSTRAINT chk_saga_max_retries_non_negative CHECK (max_retries >= 0),
    CONSTRAINT chk_saga_version_non_negative CHECK (version >= 0)
);

CREATE INDEX idx_saga_state_deadline
    ON saga_state (step_deadline_at ASC, order_id ASC)
    WHERE status NOT IN ('COMPLETED', 'FAILED', 'MANUAL_INTERVENTION');

CREATE TABLE saga_inbox (
    message_id     UUID        PRIMARY KEY,
    order_id       UUID        NOT NULL,
    message_type   VARCHAR(64) NOT NULL,
    correlation_id UUID        NOT NULL,
    processed_at   TIMESTAMPTZ NOT NULL,

    CONSTRAINT chk_saga_inbox_type_not_blank CHECK (btrim(message_type) <> '')
);

CREATE INDEX idx_saga_inbox_order_id
    ON saga_inbox (order_id);
