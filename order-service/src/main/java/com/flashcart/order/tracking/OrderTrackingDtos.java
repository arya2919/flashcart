package com.flashcart.order.tracking;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public final class OrderTrackingDtos {

    private OrderTrackingDtos() {
    }

    public record CustomerStatusEvent(
            PublicOrderStatus status,
            Instant occurredAt
    ) {
    }

    public record OrderStatusResponse(
            UUID orderId,
            PublicOrderStatus status,
            String message,
            Instant updatedAt,
            List<CustomerStatusEvent> history
    ) {
    }

    public record SagaStateView(
            String status,
            String currentStep,
            String expectedReply,
            String expectedOperationKey,
            UUID correlationId,
            int retryCount,
            int maxRetries,
            Instant stepDeadlineAt,
            Instant reservationExpiresAt,
            String failureReason,
            long version,
            Instant updatedAt
    ) {
    }

    public record TimelineStatusHistoryEntry(
            UUID id,
            String previousStatus,
            String newStatus,
            String reason,
            String changedBy,
            Instant createdAt
    ) {
    }

    public record TimelineInboxEntry(
            UUID messageId,
            String messageType,
            UUID correlationId,
            Instant processedAt
    ) {
    }

    public record TimelineOutboxEntry(
            UUID eventId,
            String eventType,
            Instant createdAt,
            Instant publishedAt
    ) {
    }

    public record OrderTimelineResponse(
            UUID orderId,
            String userId,
            String internalStatus,
            PublicOrderStatus publicStatus,
            long totalCents,
            String currency,
            long version,
            Instant createdAt,
            Instant updatedAt,
            SagaStateView saga,
            List<TimelineStatusHistoryEntry> statusHistory,
            List<TimelineInboxEntry> processedReplies,
            List<TimelineOutboxEntry> outboxEvents
    ) {
    }
}
