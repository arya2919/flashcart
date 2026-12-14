package com.flashcart.order.api.dto;

import com.flashcart.order.domain.OrderStatus;

import java.time.Instant;
import java.util.UUID;

public record OrderSummaryResponse(
        UUID id,
        String userId,
        OrderStatus status,
        long totalCents,
        String currency,
        long version,
        int itemCount,
        Instant createdAt,
        Instant updatedAt
) {
}
