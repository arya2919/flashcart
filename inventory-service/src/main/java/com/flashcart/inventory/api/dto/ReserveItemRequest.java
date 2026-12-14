package com.flashcart.inventory.api.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

public record ReserveItemRequest(
        @NotBlank(message = "sku is required")
        String sku,
        @NotNull(message = "quantity is required")
        @Positive(message = "quantity must be > 0")
        Integer quantity
) {
}
