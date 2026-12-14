package com.flashcart.common.event.catalog;

import java.time.Instant;
import java.util.UUID;

public record ProductSnapshot(
        UUID id,
        String sku,
        String name,
        String description,
        long priceCents,
        String currency,
        UUID categoryId,
        String status,
        long version,
        Instant createdAt,
        Instant updatedAt
) {
}
