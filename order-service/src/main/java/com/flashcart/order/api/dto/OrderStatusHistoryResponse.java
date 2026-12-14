package com.flashcart.order.api.dto;

import com.flashcart.order.domain.OrderStatus;

import java.time.Instant;
import java.util.UUID;

public record OrderStatusHistoryResponse(
        UUID id,
        OrderStatus previousStatus,
        OrderStatus newStatus,
        String reason,
        String changedBy,
        Instant createdAt
) {
}
