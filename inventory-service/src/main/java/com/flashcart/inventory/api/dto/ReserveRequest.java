package com.flashcart.inventory.api.dto;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;

import java.util.List;
import java.util.UUID;

public record ReserveRequest(
        @NotNull(message = "orderId is required")
        UUID orderId,
        @NotEmpty(message = "items must not be empty")
        List<@Valid ReserveItemRequest> items
) {
}
