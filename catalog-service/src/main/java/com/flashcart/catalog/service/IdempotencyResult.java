package com.flashcart.catalog.service;

public record IdempotencyResult<T>(
        int status,
        String location,
        T body,
        boolean replayed
) {
}
