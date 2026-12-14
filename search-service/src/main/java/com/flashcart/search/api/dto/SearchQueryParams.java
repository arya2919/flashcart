package com.flashcart.search.api.dto;

import java.util.UUID;

public record SearchQueryParams(
        String query,
        UUID categoryId,
        String currency,
        Long minPriceCents,
        Long maxPriceCents,
        int page,
        int size,
        SearchSort sort
) {
    public boolean hasTextQuery() {
        return query != null && !query.isBlank();
    }
}
