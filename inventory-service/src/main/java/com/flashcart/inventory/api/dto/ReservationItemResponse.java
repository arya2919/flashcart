package com.flashcart.inventory.api.dto;

import com.flashcart.inventory.domain.ReservationStatus;

import java.time.Instant;
import java.util.UUID;

public record ReservationItemResponse(
        UUID id,
        UUID orderId,
        String sku,
        int quantity,
        ReservationStatus status,
        Instant expiresAt,
        Instant createdAt,
        Instant updatedAt
) {
}
