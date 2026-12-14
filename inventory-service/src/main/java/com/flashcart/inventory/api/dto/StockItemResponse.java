package com.flashcart.inventory.api.dto;

import java.time.Instant;

public record StockItemResponse(
        String sku,
        int onHand,
        int reserved,
        int available,
        long version,
        Instant updatedAt
) {
    public static StockItemResponse of(String sku, int onHand, int reserved, long version, Instant updatedAt) {
        return new StockItemResponse(sku, onHand, reserved, onHand - reserved, version, updatedAt);
    }
}
