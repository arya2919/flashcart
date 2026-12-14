package com.flashcart.search.api.dto;

import com.flashcart.search.api.error.SearchException;
import org.springframework.http.HttpStatus;

import java.util.Locale;

public enum SearchSort {
    RELEVANCE("relevance"),
    PRICE_ASC("price_asc"),
    PRICE_DESC("price_desc");

    private final String metricTag;

    SearchSort(String metricTag) {
        this.metricTag = metricTag;
    }

    public String metricTag() {
        return metricTag;
    }

    public boolean isPriceSort() {
        return this == PRICE_ASC || this == PRICE_DESC;
    }

    public static SearchSort parse(String raw) {
        if (raw == null || raw.isBlank()) {
            return RELEVANCE;
        }
        String normalized = raw.trim().toLowerCase(Locale.ROOT);
        return switch (normalized) {
            case "relevance" -> RELEVANCE;
            case "price_asc", "price,asc" -> PRICE_ASC;
            case "price_desc", "price,desc" -> PRICE_DESC;
            default -> throw new SearchException(
                    HttpStatus.BAD_REQUEST,
                    "INVALID_PARAMETER",
                    "Unsupported sort value: '" + raw + "'. Allowed: relevance, price_asc, price_desc"
            );
        };
    }
}
