package com.flashcart.outbox;

import java.time.Instant;
import java.util.UUID;

public record OutboxRecord(
        UUID id,
        String aggregateType,
        UUID aggregateId,
        String eventType,
        String payload,
        Instant createdAt,
        String traceparent,
        String tracestate
) {
    public OutboxRecord(
            UUID id,
            String aggregateType,
            UUID aggregateId,
            String eventType,
            String payload,
            Instant createdAt
    ) {
        this(id, aggregateType, aggregateId, eventType, payload, createdAt, null, null);
    }
}
