package com.flashcart.order.event;

import com.flashcart.order.domain.OrderStatus;

import java.util.List;
import java.util.UUID;

public record OrderCreatedEventPayload(
        UUID orderId,
        String userId,
        OrderStatus status,
        long totalCents,
        String currency,
        long aggregateVersion,
        List<OrderCreatedItemPayload> items
) {
    public record OrderCreatedItemPayload(
            UUID productId,
            String sku,
            String nameSnapshot,
            long unitPriceCents,
            int quantity,
            long lineTotalCents
    ) {
    }
}
