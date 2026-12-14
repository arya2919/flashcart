CREATE TABLE processed_message (
    message_id       UUID         PRIMARY KEY,
    order_id         UUID         NOT NULL,
    message_type     VARCHAR(64)  NOT NULL,
    operation_key    VARCHAR(128) NOT NULL,
    reply_event_id   UUID         NULL,
    reply_event_type VARCHAR(64)  NULL,
    reply_payload    JSONB        NULL,
    processed_at     TIMESTAMPTZ  NOT NULL,

    CONSTRAINT chk_inv_pm_type_not_blank CHECK (btrim(message_type) <> ''),
    CONSTRAINT chk_inv_pm_op_key_not_blank CHECK (btrim(operation_key) <> '')
);

CREATE INDEX idx_processed_message_order_id
    ON processed_message (order_id);

CREATE TABLE outbox_event (
    id             UUID         PRIMARY KEY,
    aggregate_type VARCHAR(64)  NOT NULL,
    aggregate_id   UUID         NOT NULL,
    event_type     VARCHAR(64)  NOT NULL,
    payload        JSONB        NOT NULL,
    created_at     TIMESTAMPTZ  NOT NULL,
    published_at   TIMESTAMPTZ  NULL,

    CONSTRAINT chk_inv_outbox_agg_not_blank CHECK (btrim(aggregate_type) <> ''),
    CONSTRAINT chk_inv_outbox_type_not_blank CHECK (btrim(event_type) <> ''),
    CONSTRAINT chk_inv_outbox_payload_object CHECK (jsonb_typeof(payload) = 'object')
);

CREATE INDEX idx_outbox_event_unpublished
    ON outbox_event (created_at, id)
    WHERE published_at IS NULL;
