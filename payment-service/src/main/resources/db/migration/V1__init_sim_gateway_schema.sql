CREATE TABLE sim_gateway_charge (
    idempotency_key     VARCHAR(128) PRIMARY KEY,
    gateway_ref         VARCHAR(128) NOT NULL UNIQUE,
    order_id            UUID         NOT NULL,
    amount_cents        BIGINT       NOT NULL,
    currency            VARCHAR(3)   NOT NULL,
    status              VARCHAR(24)  NOT NULL,
    failure_reason      VARCHAR(255) NULL,
    request_fingerprint VARCHAR(64)  NOT NULL,
    http_attempts       INTEGER      NOT NULL DEFAULT 1,
    created_at          TIMESTAMPTZ  NOT NULL,
    updated_at          TIMESTAMPTZ  NOT NULL,

    CONSTRAINT chk_sim_charge_key_not_blank CHECK (btrim(idempotency_key) <> ''),
    CONSTRAINT chk_sim_charge_ref_not_blank CHECK (btrim(gateway_ref) <> ''),
    CONSTRAINT chk_sim_charge_amount_positive CHECK (amount_cents > 0),
    CONSTRAINT chk_sim_charge_currency_iso CHECK (currency ~ '^[A-Z]{3}$'),
    CONSTRAINT chk_sim_charge_status_valid CHECK (status IN ('CAPTURED', 'DECLINED')),
    CONSTRAINT chk_sim_charge_fingerprint_len CHECK (char_length(request_fingerprint) = 64),
    CONSTRAINT chk_sim_charge_http_attempts_positive CHECK (http_attempts >= 1)
);

CREATE TABLE sim_gateway_refund (
    idempotency_key     VARCHAR(128) PRIMARY KEY,
    gateway_refund_ref  VARCHAR(128) NOT NULL UNIQUE,
    charge_gateway_ref  VARCHAR(128) NOT NULL REFERENCES sim_gateway_charge (gateway_ref),
    amount_cents        BIGINT       NOT NULL,
    currency            VARCHAR(3)   NOT NULL,
    status              VARCHAR(24)  NOT NULL,
    failure_reason      VARCHAR(255) NULL,
    request_fingerprint VARCHAR(64)  NOT NULL,
    http_attempts       INTEGER      NOT NULL DEFAULT 1,
    created_at          TIMESTAMPTZ  NOT NULL,
    updated_at          TIMESTAMPTZ  NOT NULL,

    CONSTRAINT chk_sim_refund_key_not_blank CHECK (btrim(idempotency_key) <> ''),
    CONSTRAINT chk_sim_refund_ref_not_blank CHECK (btrim(gateway_refund_ref) <> ''),
    CONSTRAINT chk_sim_refund_amount_positive CHECK (amount_cents > 0),
    CONSTRAINT chk_sim_refund_currency_iso CHECK (currency ~ '^[A-Z]{3}$'),
    CONSTRAINT chk_sim_refund_status_valid CHECK (status IN ('COMPLETED', 'FAILED')),
    CONSTRAINT chk_sim_refund_fingerprint_len CHECK (char_length(request_fingerprint) = 64),
    CONSTRAINT chk_sim_refund_http_attempts_positive CHECK (http_attempts >= 1)
);
