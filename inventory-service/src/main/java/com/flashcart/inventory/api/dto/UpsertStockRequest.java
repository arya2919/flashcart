package com.flashcart.inventory.api.dto;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

public record UpsertStockRequest(
        @NotNull(message = "onHand is required")
        @Min(value = 0, message = "onHand must be >= 0")
        Integer onHand
) {
}
