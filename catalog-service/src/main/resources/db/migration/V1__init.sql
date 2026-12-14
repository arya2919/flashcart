-- Phase 1: Catalog Service initial schema (Flyway V1)
-- Tables: category, product, outbox_event

CREATE TABLE category (
    id        UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    name      VARCHAR(120) NOT NULL,
    parent_id UUID         NULL,

    CONSTRAINT chk_category_name_not_blank CHECK (btrim(name) <> ''),
    CONSTRAINT fk_category_parent          FOREIGN KEY (parent_id) REFERENCES category (id) ON DELETE RESTRICT,
    CONSTRAINT chk_category_no_self_ref    CHECK (parent_id IS NULL OR parent_id <> id),
    CONSTRAINT uq_category_parent_name     UNIQUE NULLS NOT DISTINCT (parent_id, name)
);

CREATE TABLE product (
    id          UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    sku         VARCHAR(64)  NOT NULL,
    name        VARCHAR(200) NOT NULL,
    description TEXT         NOT NULL DEFAULT '',
    price_cents BIGINT       NOT NULL,
    currency    CHAR(3)      NOT NULL,
    category_id UUID         NOT NULL,
    status      VARCHAR(16)  NOT NULL DEFAULT 'ACTIVE',
    version     BIGINT       NOT NULL DEFAULT 0,
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ  NOT NULL DEFAULT now(),

    CONSTRAINT uq_product_sku                   UNIQUE (sku),
    CONSTRAINT chk_product_sku_format           CHECK (sku ~ '^[A-Z0-9][A-Z0-9_-]{1,63}$'),
    CONSTRAINT chk_product_name_not_blank       CHECK (btrim(name) <> ''),
    CONSTRAINT chk_product_price_non_negative   CHECK (price_cents >= 0),
    CONSTRAINT chk_product_currency_supported   CHECK (currency IN ('USD', 'EUR', 'GBP', 'INR')),
    CONSTRAINT fk_product_category              FOREIGN KEY (category_id) REFERENCES category (id) ON DELETE RESTRICT,
    CONSTRAINT chk_product_status_valid         CHECK (status IN ('ACTIVE', 'INACTIVE')),
    CONSTRAINT chk_product_version_non_negative CHECK (version >= 0)
);

CREATE TABLE outbox_event (
    id             UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_type VARCHAR(64)  NOT NULL,
    aggregate_id   UUID         NOT NULL,
    event_type     VARCHAR(128) NOT NULL,
    payload        JSONB        NOT NULL,
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    published_at   TIMESTAMPTZ  NULL,

    CONSTRAINT chk_outbox_aggregate_type_not_blank CHECK (btrim(aggregate_type) <> ''),
    CONSTRAINT chk_outbox_event_type_not_blank     CHECK (btrim(event_type) <> ''),
    CONSTRAINT chk_outbox_payload_object           CHECK (jsonb_typeof(payload) = 'object')
);

CREATE INDEX idx_product_category_created
    ON product (category_id, created_at DESC, id DESC);

CREATE INDEX idx_product_status_created
    ON product (status, created_at DESC, id DESC);

CREATE INDEX idx_outbox_event_unpublished
    ON outbox_event (created_at, id)
    WHERE published_at IS NULL;
