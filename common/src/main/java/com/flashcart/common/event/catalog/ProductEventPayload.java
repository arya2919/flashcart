package com.flashcart.common.event.catalog;

import java.util.UUID;

public record ProductEventPayload(
        int schemaVersion,
        UUID aggregateId,
        long aggregateVersion,
        ProductSnapshot product
) {
}
