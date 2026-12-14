package com.flashcart.cart.api.dto;

import java.util.List;
import java.util.Map;

public record CartResponse(
        String userId,
        List<CartItemResponse> items,
        int itemCount,
        int totalQuantity,
        Map<String, Long> subtotalsByCurrency,
        boolean stale
) {
    public CartResponse(
            String userId,
            List<CartItemResponse> items,
            int itemCount,
            int totalQuantity,
            Map<String, Long> subtotalsByCurrency
    ) {
        this(userId, items, itemCount, totalQuantity, subtotalsByCurrency, false);
    }
}
