CREATE TABLE payment_command_inbox (
    message_id       UUID         PRIMARY KEY,
    order_id         UUID         NOT NULL,
    correlation_id   UUID         NOT NULL,
    message_type     VARCHAR(64)  NOT NULL,
    operation_key    VARCHAR(128) NOT NULL,
    status           VARCHAR(32)  NOT NULL,
    reply_event_id   UUID         NULL,
    reply_event_type VARCHAR(64)  NULL,
    reply_payload    JSONB        NULL,
    created_at       TIMESTAMPTZ  NOT NULL,
    updated_at       TIMESTAMPTZ  NOT NULL,

    CONSTRAINT chk_pay_inbox_type_not_blank CHECK (btrim(message_type) <> ''),
    CONSTRAINT chk_pay_inbox_op_not_blank CHECK (btrim(operation_key) <> ''),
    CONSTRAINT chk_pay_inbox_status_valid CHECK (status IN ('IN_PROGRESS', 'WAITING_RECONCILIATION', 'COMPLETED'))
);

CREATE INDEX idx_payment_command_inbox_order_waiting
    ON payment_command_inbox (order_id, message_type)
    WHERE status = 'WAITING_RECONCILIATION';
