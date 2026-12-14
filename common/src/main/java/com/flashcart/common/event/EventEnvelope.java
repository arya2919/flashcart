package com.flashcart.common.event;

import java.time.Instant;
import java.util.UUID;

public record EventEnvelope<T>(
        UUID eventId,
        String eventType,
        String source,
        Instant occurredAt,
        T payload
) {
}
