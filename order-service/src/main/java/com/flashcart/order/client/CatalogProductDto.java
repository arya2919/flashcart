package com.flashcart.order.client;

import java.util.UUID;

public record CatalogProductDto(
        UUID id,
        String sku,
        String name,
        long priceCents,
        String currency,
        String status,
        long version
) {
    public boolean isActive() {
        return "ACTIVE".equalsIgnoreCase(status);
    }
}
