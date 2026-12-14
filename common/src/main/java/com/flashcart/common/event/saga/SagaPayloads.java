package com.flashcart.common.event.saga;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public final class SagaPayloads {

    private SagaPayloads() {
    }

    public record ReserveInventoryItem(String sku, int quantity) {
    }

    public record ReserveInventoryCommand(UUID orderId, List<ReserveInventoryItem> items) {
    }

    public record ConfirmInventoryCommand(UUID orderId) {
    }

    public record ReleaseInventoryCommand(UUID orderId, String reason) {
    }

    public record ChargePaymentCommand(UUID orderId, long amountCents, String currency) {
    }

    public record RefundPaymentCommand(UUID orderId, String reason) {
    }

    public record InventoryReservedReply(UUID orderId, Instant expiresAt) {
    }

    public record InventoryReservationFailedReply(UUID orderId, String errorCode, String failingSku, String reason) {
    }

    public record InventoryConfirmedReply(UUID orderId) {
    }

    public record InventoryConfirmFailedReply(UUID orderId, String errorCode, String reason) {
    }

    public record InventoryReleasedReply(UUID orderId) {
    }

    public record InventoryReleaseFailedReply(UUID orderId, String errorCode, String reason, boolean retryable) {
    }

    public record InventoryReservationExpiredEvent(UUID orderId, List<String> skus, Instant expiredAt) {
    }

    public record PaymentCapturedReply(
            UUID paymentId,
            UUID orderId,
            long amountCents,
            String currency,
            String gatewayRef
    ) {
    }

    public record PaymentDeclinedReply(UUID paymentId, UUID orderId, String reason) {
    }

    public record PaymentRefundedReply(UUID paymentId, UUID orderId, String gatewayRefundRef) {
    }

    public record PaymentRefundFailedReply(UUID paymentId, UUID orderId, String reason, boolean retryable) {
    }
}
