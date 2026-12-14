package com.flashcart.search.index;

import com.flashcart.common.event.catalog.ProductSnapshot;

import java.time.Instant;
import java.util.UUID;

public record ProductDocument(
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
    public static ProductDocument fromSnapshot(ProductSnapshot snapshot, long aggregateVersion, String effectiveStatus) {
        return new ProductDocument(
                snapshot.id(),
                snapshot.sku(),
                snapshot.name(),
                snapshot.description(),
                snapshot.priceCents(),
                snapshot.currency(),
                snapshot.categoryId(),
                effectiveStatus,
                aggregateVersion,
                snapshot.createdAt(),
                snapshot.updatedAt()
        );
    }
}
