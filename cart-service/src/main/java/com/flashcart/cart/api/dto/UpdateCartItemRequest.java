package com.flashcart.cart.api.dto;

import jakarta.validation.constraints.NotNull;

public record UpdateCartItemRequest(
        @NotNull(message = "quantity is required")
        Integer quantity
) {
}
