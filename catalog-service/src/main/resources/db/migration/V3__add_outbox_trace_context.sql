ALTER TABLE outbox_event
    ADD COLUMN traceparent VARCHAR(128) NULL,
    ADD COLUMN tracestate  VARCHAR(512) NULL;
