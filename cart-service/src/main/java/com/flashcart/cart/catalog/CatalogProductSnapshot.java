package com.flashcart.cart.catalog;

import java.time.Instant;
import java.util.UUID;

public record CatalogProductSnapshot(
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
    public boolean isActive() {
        return "ACTIVE".equalsIgnoreCase(status);
    }
}
