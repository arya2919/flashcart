CREATE TABLE stock_item (
    sku        VARCHAR(64) PRIMARY KEY,
    on_hand    INTEGER     NOT NULL,
    reserved   INTEGER     NOT NULL,
    version    BIGINT      NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL,
    CONSTRAINT chk_stock_item_on_hand_non_negative CHECK (on_hand >= 0),
    CONSTRAINT chk_stock_item_reserved_non_negative CHECK (reserved >= 0),
    CONSTRAINT chk_stock_item_reserved_lte_on_hand CHECK (reserved <= on_hand)
);

CREATE TABLE reservation_order (
    order_id            UUID         PRIMARY KEY,
    idempotency_key     VARCHAR(128) NOT NULL UNIQUE,
    request_fingerprint VARCHAR(64)  NOT NULL,
    created_at          TIMESTAMPTZ  NOT NULL
);

CREATE TABLE reservation (
    id         UUID        PRIMARY KEY,
    order_id   UUID        NOT NULL,
    sku        VARCHAR(64) NOT NULL REFERENCES stock_item (sku),
    quantity   INTEGER     NOT NULL,
    status     VARCHAR(16) NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    CONSTRAINT uq_reservation_order_sku UNIQUE (order_id, sku),
    CONSTRAINT chk_reservation_quantity_positive CHECK (quantity > 0),
    CONSTRAINT chk_reservation_status CHECK (status IN ('HELD', 'CONFIRMED', 'RELEASED', 'EXPIRED'))
);

CREATE INDEX idx_reservation_order_id ON reservation (order_id);
CREATE INDEX idx_reservation_held_expires_at ON reservation (expires_at, id) WHERE status = 'HELD';
