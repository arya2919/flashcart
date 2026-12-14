package com.flashcart.search.reindex;

public record CatalogExportCounts(
        long total,
        long active,
        long inactive
) {
}
