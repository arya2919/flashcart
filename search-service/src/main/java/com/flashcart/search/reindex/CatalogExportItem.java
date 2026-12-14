package com.flashcart.search.reindex;

import com.flashcart.search.index.ProductDocument;

import java.time.Instant;
import java.util.UUID;

public record CatalogExportItem(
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
    public ProductDocument toDocument() {
        return new ProductDocument(
                id,
                sku,
                name,
                description,
                priceCents,
                currency,
                categoryId,
                status,
                version,
                createdAt,
                updatedAt
        );
    }
}
