CREATE TABLE orders (
    id          UUID         PRIMARY KEY,
    user_id     VARCHAR(64)  NOT NULL,
    status      VARCHAR(32)  NOT NULL,
    total_cents BIGINT       NOT NULL,
    currency    VARCHAR(3)   NOT NULL,
    version     BIGINT       NOT NULL DEFAULT 0,
    created_at  TIMESTAMPTZ  NOT NULL,
    updated_at  TIMESTAMPTZ  NOT NULL,

    CONSTRAINT chk_orders_user_id_not_blank CHECK (btrim(user_id) <> ''),
    CONSTRAINT chk_orders_status_valid CHECK (
        status IN (
            'PENDING',
            'INVENTORY_RESERVED',
            'PAYMENT_PENDING',
            'PAID',
            'CONFIRMED',
            'CANCELLED',
            'FAILED'
        )
    ),
    CONSTRAINT chk_orders_total_non_negative CHECK (total_cents >= 0),
    CONSTRAINT chk_orders_currency_iso CHECK (currency ~ '^[A-Z]{3}$'),
    CONSTRAINT chk_orders_version_non_negative CHECK (version >= 0)
);

CREATE INDEX idx_orders_user_created
    ON orders (user_id, created_at DESC, id DESC);

CREATE TABLE order_item (
    id               UUID         PRIMARY KEY,
    order_id         UUID         NOT NULL REFERENCES orders (id),
    product_id       UUID         NOT NULL,
    sku              VARCHAR(64)  NOT NULL,
    name_snapshot    VARCHAR(255) NOT NULL,
    unit_price_cents BIGINT       NOT NULL,
    quantity         INTEGER      NOT NULL,
    line_total_cents BIGINT       NOT NULL,

    CONSTRAINT uq_order_item_order_product UNIQUE (order_id, product_id),
    CONSTRAINT chk_order_item_sku_not_blank CHECK (btrim(sku) <> ''),
    CONSTRAINT chk_order_item_name_not_blank CHECK (btrim(name_snapshot) <> ''),
    CONSTRAINT chk_order_item_unit_price_non_negative CHECK (unit_price_cents >= 0),
    CONSTRAINT chk_order_item_quantity_range CHECK (quantity > 0 AND quantity <= 99),
    CONSTRAINT chk_order_item_line_total_consistent CHECK (line_total_cents = unit_price_cents * quantity)
);

CREATE INDEX idx_order_item_order_id
    ON order_item (order_id);

CREATE TABLE order_status_history (
    id              UUID         PRIMARY KEY,
    order_id        UUID         NOT NULL REFERENCES orders (id),
    previous_status VARCHAR(32)  NULL,
    new_status      VARCHAR(32)  NOT NULL,
    reason          VARCHAR(255) NOT NULL,
    changed_by      VARCHAR(64)  NOT NULL,
    created_at      TIMESTAMPTZ  NOT NULL,

    CONSTRAINT chk_order_history_prev_valid CHECK (
        previous_status IS NULL OR previous_status IN (
            'PENDING',
            'INVENTORY_RESERVED',
            'PAYMENT_PENDING',
            'PAID',
            'CONFIRMED',
            'CANCELLED',
            'FAILED'
        )
    ),
    CONSTRAINT chk_order_history_new_valid CHECK (
        new_status IN (
            'PENDING',
            'INVENTORY_RESERVED',
            'PAYMENT_PENDING',
            'PAID',
            'CONFIRMED',
            'CANCELLED',
            'FAILED'
        )
    ),
    CONSTRAINT chk_order_history_reason_not_blank CHECK (btrim(reason) <> ''),
    CONSTRAINT chk_order_history_changed_by_not_blank CHECK (btrim(changed_by) <> '')
);

CREATE INDEX idx_order_status_history_order
    ON order_status_history (order_id, created_at ASC, id ASC);

CREATE TABLE order_idempotency (
    user_id             VARCHAR(64)  NOT NULL,
    idempotency_key     VARCHAR(128) NOT NULL,
    request_fingerprint VARCHAR(64)  NOT NULL,
    order_id            UUID         NULL REFERENCES orders (id),
    created_at          TIMESTAMPTZ  NOT NULL,
    expires_at          TIMESTAMPTZ  NOT NULL,

    PRIMARY KEY (user_id, idempotency_key),
    CONSTRAINT chk_order_idem_user_not_blank CHECK (btrim(user_id) <> ''),
    CONSTRAINT chk_order_idem_key_not_blank CHECK (btrim(idempotency_key) <> ''),
    CONSTRAINT chk_order_idem_fingerprint_len CHECK (char_length(request_fingerprint) = 64)
);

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
