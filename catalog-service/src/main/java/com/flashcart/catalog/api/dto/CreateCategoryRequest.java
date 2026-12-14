package com.flashcart.catalog.api.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

import java.util.UUID;

public record CreateCategoryRequest(
        @NotBlank(message = "Category name must not be blank")
        @Size(max = 120, message = "Category name must be at most 120 characters")
        String name,
        UUID parentId
) {
}
