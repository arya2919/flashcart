package com.flashcart.common.event.saga;

import java.time.Instant;
import java.util.UUID;

public record SagaMessage<T>(
        UUID messageId,
        UUID orderId,
        UUID correlationId,
        UUID causationId,
        String operationKey,
        String messageType,
        int schemaVersion,
        String source,
        Instant occurredAt,
        T payload
) {
}
