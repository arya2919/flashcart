CREATE TABLE payment (
    id                      UUID         PRIMARY KEY,
    order_id                UUID         NOT NULL UNIQUE,
    amount_cents            BIGINT       NOT NULL,
    currency                VARCHAR(3)   NOT NULL,
    status                  VARCHAR(24)  NOT NULL,
    gateway_ref             VARCHAR(128) NULL,
    gateway_idempotency_key VARCHAR(128) NOT NULL UNIQUE,
    idempotency_key         VARCHAR(128) NOT NULL UNIQUE,
    request_fingerprint     VARCHAR(64)  NOT NULL,
    attempts                INTEGER      NOT NULL DEFAULT 0,
    failure_reason          VARCHAR(255) NULL,
    last_attempt_at         TIMESTAMPTZ  NULL,
    version                 BIGINT       NOT NULL DEFAULT 0,
    created_at              TIMESTAMPTZ  NOT NULL,
    updated_at              TIMESTAMPTZ  NOT NULL,

    CONSTRAINT chk_payment_amount_positive CHECK (amount_cents > 0),
    CONSTRAINT chk_payment_currency_iso CHECK (currency ~ '^[A-Z]{3}$'),
    CONSTRAINT chk_payment_status_valid CHECK (
        status IN ('INITIATED', 'AUTHORIZED', 'CAPTURED', 'DECLINED', 'REFUNDED', 'UNKNOWN')
    ),
    CONSTRAINT chk_payment_gw_key_not_blank CHECK (btrim(gateway_idempotency_key) <> ''),
    CONSTRAINT chk_payment_idem_key_not_blank CHECK (btrim(idempotency_key) <> ''),
    CONSTRAINT chk_payment_fingerprint_len CHECK (char_length(request_fingerprint) = 64),
    CONSTRAINT chk_payment_attempts_non_negative CHECK (attempts >= 0),
    CONSTRAINT chk_payment_version_non_negative CHECK (version >= 0)
);

CREATE INDEX idx_payment_reconcile
    ON payment (updated_at ASC, id ASC)
    WHERE status IN ('INITIATED', 'UNKNOWN');

CREATE TABLE payment_refund (
    id                      UUID         PRIMARY KEY,
    payment_id              UUID         NOT NULL UNIQUE REFERENCES payment (id),
    order_id                UUID         NOT NULL UNIQUE,
    amount_cents            BIGINT       NOT NULL,
    currency                VARCHAR(3)   NOT NULL,
    status                  VARCHAR(24)  NOT NULL,
    idempotency_key         VARCHAR(128) NOT NULL UNIQUE,
    gateway_idempotency_key VARCHAR(128) NOT NULL UNIQUE,
    gateway_refund_ref      VARCHAR(128) NULL,
    request_fingerprint     VARCHAR(64)  NOT NULL,
    attempts                INTEGER      NOT NULL DEFAULT 0,
    failure_reason          VARCHAR(255) NULL,
    last_attempt_at         TIMESTAMPTZ  NULL,
    version                 BIGINT       NOT NULL DEFAULT 0,
    created_at              TIMESTAMPTZ  NOT NULL,
    updated_at              TIMESTAMPTZ  NOT NULL,

    CONSTRAINT chk_refund_amount_positive CHECK (amount_cents > 0),
    CONSTRAINT chk_refund_currency_iso CHECK (currency ~ '^[A-Z]{3}$'),
    CONSTRAINT chk_refund_status_valid CHECK (status IN ('INITIATED', 'COMPLETED', 'FAILED', 'UNKNOWN')),
    CONSTRAINT chk_refund_idem_key_not_blank CHECK (btrim(idempotency_key) <> ''),
    CONSTRAINT chk_refund_gw_key_not_blank CHECK (btrim(gateway_idempotency_key) <> ''),
    CONSTRAINT chk_refund_fingerprint_len CHECK (char_length(request_fingerprint) = 64),
    CONSTRAINT chk_refund_attempts_non_negative CHECK (attempts >= 0),
    CONSTRAINT chk_refund_version_non_negative CHECK (version >= 0)
);

CREATE INDEX idx_payment_refund_reconcile
    ON payment_refund (updated_at ASC, id ASC)
    WHERE status IN ('INITIATED', 'UNKNOWN');

CREATE TABLE outbox_event (
    id             UUID         PRIMARY KEY,
    aggregate_type VARCHAR(64)  NOT NULL,
    aggregate_id   UUID         NOT NULL,
    event_type     VARCHAR(64)  NOT NULL,
    payload        JSONB        NOT NULL,
    created_at     TIMESTAMPTZ  NOT NULL,
    published_at   TIMESTAMPTZ  NULL,

    CONSTRAINT chk_outbox_aggregate_type_not_blank CHECK (btrim(aggregate_type) <> ''),
    CONSTRAINT chk_outbox_event_type_not_blank CHECK (btrim(event_type) <> ''),
    CONSTRAINT chk_outbox_payload_object CHECK (jsonb_typeof(payload) = 'object')
);

CREATE INDEX idx_outbox_event_unpublished
    ON outbox_event (created_at, id)
    WHERE published_at IS NULL;
