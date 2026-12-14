package com.flashcart.inventory.api.dto;

import com.flashcart.inventory.domain.ReservationStatus;

import java.util.List;
import java.util.UUID;

public record ReservationOrderResponse(
        UUID orderId,
        ReservationStatus status,
        List<ReservationItemResponse> items
) {
}
