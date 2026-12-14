package com.flashcart.catalog.api.dto;

import java.util.List;
import java.util.UUID;

public record ProductExportBatch(
        List<ProductExportItem> items,
        UUID nextAfterId,
        boolean hasMore
) {
}
