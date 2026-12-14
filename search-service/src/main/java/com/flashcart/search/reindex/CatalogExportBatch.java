package com.flashcart.search.reindex;

import java.util.List;
import java.util.UUID;

public record CatalogExportBatch(
        List<CatalogExportItem> items,
        UUID nextAfterId,
        boolean hasMore
) {
}
