package com.flashcart.catalog.api.dto;

import java.util.UUID;

public record CategoryResponse(
        UUID id,
        String name,
        UUID parentId
) {
}
