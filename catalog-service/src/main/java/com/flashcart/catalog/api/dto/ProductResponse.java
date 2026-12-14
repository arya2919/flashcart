package com.flashcart.catalog.api.dto;

import com.flashcart.catalog.domain.ProductStatus;

import java.time.Instant;
import java.util.UUID;

public record ProductResponse(
        UUID id,
        String sku,
        String name,
        String description,
        long priceCents,
        String currency,
        UUID categoryId,
        ProductStatus status,
        long version,
        Instant createdAt,
        Instant updatedAt
) {
}
