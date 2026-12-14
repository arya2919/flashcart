package com.flashcart.catalog.api.dto;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.util.UUID;

public record UpdateProductRequest(
        @NotBlank(message = "SKU must not be blank")
        String sku,

        @NotBlank(message = "Product name must not be blank")
        @Size(max = 200, message = "Product name must be at most 200 characters")
        String name,

        String description,

        @NotNull(message = "Price in cents is required")
        @Min(value = 0, message = "Price in cents must be non-negative")
        Long priceCents,

        @NotBlank(message = "Currency is required")
        String currency,

        @NotNull(message = "Category ID is required")
        UUID categoryId,

        @NotNull(message = "Expected version is required")
        @Min(value = 0, message = "Expected version must be non-negative")
        Long version
) {
}
