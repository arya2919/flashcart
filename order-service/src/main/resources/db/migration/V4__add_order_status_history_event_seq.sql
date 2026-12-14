ALTER TABLE order_status_history
    ADD COLUMN event_seq BIGINT GENERATED ALWAYS AS IDENTITY NOT NULL;

CREATE UNIQUE INDEX uq_order_status_history_event_seq
    ON order_status_history (event_seq);

CREATE INDEX idx_order_status_history_order_seq
    ON order_status_history (order_id, event_seq ASC);
