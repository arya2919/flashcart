package com.flashcart.order.sse;

import com.flashcart.order.tracking.PublicOrderStatus;

import java.time.Instant;
import java.util.UUID;

/**
 * Customer-facing SSE event payload emitted on GET /orders/{id}/events.
 * Contains only public status and message — never internal failure reasons or raw Saga states.
 */
public record OrderStatusSseEvent(
        UUID orderId,
        long eventSeq,
        PublicOrderStatus status,
        String message,
        Instant timestamp
) {
}
