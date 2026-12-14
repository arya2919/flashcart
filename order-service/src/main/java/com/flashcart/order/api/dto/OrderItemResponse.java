package com.flashcart.order.api.dto;

import java.util.UUID;

public record OrderItemResponse(
        UUID id,
        UUID productId,
        String sku,
        String nameSnapshot,
        long unitPriceCents,
        int quantity,
        long lineTotalCents
) {
}
