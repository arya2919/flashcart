package com.flashcart.order.api.dto;

import java.util.UUID;

public record CreateOrderItemRequest(
        UUID productId,
        Integer quantity,
        Long expectedUnitPriceCents
) {
    public CreateOrderItemRequest(UUID productId, Integer quantity) {
        this(productId, quantity, null);
    }
}
