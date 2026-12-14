package com.flashcart.catalog.api.dto;

public record ProductExportCounts(
        long total,
        long active,
        long inactive
) {
}
