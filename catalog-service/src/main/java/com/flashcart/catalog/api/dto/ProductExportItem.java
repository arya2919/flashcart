package com.flashcart.catalog.api.dto;

import com.flashcart.catalog.domain.ProductEntity;

import java.time.Instant;
import java.util.UUID;

public record ProductExportItem(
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
    public static ProductExportItem fromEntity(ProductEntity entity) {
        long version = entity.getVersion() != null ? entity.getVersion() : 0L;
        return new ProductExportItem(
                entity.getId(),
                entity.getSku(),
                entity.getName(),
                entity.getDescription(),
                entity.getPriceCents(),
                entity.getCurrency(),
                entity.getCategoryId(),
                entity.getStatus().name(),
                version,
                entity.getCreatedAt(),
                entity.getUpdatedAt()
        );
    }
}
