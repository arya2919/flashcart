package com.flashcart.cart.api.dto;

import java.util.UUID;

public record CartItemResponse(
        UUID productId,
        String sku,
        String name,
        Long unitPriceCents,
        String currency,
        int quantity,
        Long lineTotalCents,
        boolean available,
        boolean stale
) {
    public CartItemResponse(
            UUID productId,
            String sku,
            String name,
            Long unitPriceCents,
            String currency,
            int quantity,
            Long lineTotalCents,
            boolean available
    ) {
        this(productId, sku, name, unitPriceCents, currency, quantity, lineTotalCents, available, false);
    }
}
