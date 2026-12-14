-- Phase 1: Durable idempotency keys for catalog-service write endpoints (Flyway V2)

CREATE TABLE idempotency_key (
    key               VARCHAR(128) NOT NULL,
    operation         VARCHAR(64)  NOT NULL,
    request_hash      CHAR(64)     NOT NULL,
    status            VARCHAR(16)  NOT NULL,
    response_status   INT          NULL,
    response_location VARCHAR(255) NULL,
    response_body     JSONB        NULL,
    created_at        TIMESTAMPTZ  NOT NULL DEFAULT now(),
    expires_at        TIMESTAMPTZ  NOT NULL DEFAULT (now() + INTERVAL '24 hours'),

    PRIMARY KEY (key, operation),
    CONSTRAINT chk_idem_key_not_blank       CHECK (btrim(key) <> ''),
    CONSTRAINT chk_idem_operation_not_blank CHECK (btrim(operation) <> ''),
    CONSTRAINT chk_idem_status_valid        CHECK (status IN ('IN_PROGRESS', 'COMPLETED'))
);

CREATE INDEX idx_idempotency_key_expires_at ON idempotency_key (expires_at);
