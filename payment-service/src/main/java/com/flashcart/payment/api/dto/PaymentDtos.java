package com.flashcart.payment.api.dto;

import com.flashcart.payment.domain.PaymentStatus;
import com.flashcart.payment.domain.RefundStatus;

import java.time.Instant;
import java.util.UUID;

public final class PaymentDtos {

    private PaymentDtos() {
    }

    public record ChargePaymentRequest(
            UUID orderId,
            Long amountCents,
            String currency
    ) {
    }

    public record PaymentResponse(
            UUID id,
            UUID orderId,
            long amountCents,
            String currency,
            PaymentStatus status,
            String gatewayRef,
            String idempotencyKey,
            int attempts,
            String failureReason,
            long version,
            Instant createdAt,
            Instant updatedAt
    ) {
    }

    public record RefundResponse(
            UUID id,
            UUID paymentId,
            UUID orderId,
            long amountCents,
            String currency,
            RefundStatus status,
            String gatewayRefundRef,
            String idempotencyKey,
            int attempts,
            String failureReason,
            long version,
            Instant createdAt,
            Instant updatedAt
    ) {
    }
}
