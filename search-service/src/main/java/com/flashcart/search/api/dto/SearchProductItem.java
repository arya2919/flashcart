package com.flashcart.search.api.dto;

import com.flashcart.search.index.ProductDocument;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

public record SearchProductItem(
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
        Instant updatedAt,
        Double score,
        Map<String, List<String>> highlights
) {
    public static SearchProductItem fromDocument(
            ProductDocument doc,
            Double score,
            Map<String, List<String>> highlights
    ) {
        Double normalizedScore = (score == null || score.isNaN() || score.isInfinite()) ? null : score;
        Map<String, List<String>> safeHighlights = highlights == null ? Map.of() : highlights;
        return new SearchProductItem(
                doc.id(),
                doc.sku(),
                doc.name(),
                doc.description(),
                doc.priceCents(),
                doc.currency(),
                doc.categoryId(),
                doc.status(),
                doc.version(),
                doc.createdAt(),
                doc.updatedAt(),
                normalizedScore,
                safeHighlights
        );
    }
}
