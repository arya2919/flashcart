package com.flashcart.payment.event;

import com.flashcart.payment.domain.PaymentStatus;

import java.util.UUID;

public record PaymentEventPayload(
        UUID paymentId,
        UUID orderId,
        long amountCents,
        String currency,
        PaymentStatus status,
        String gatewayRef,
        String failureReason,
        long aggregateVersion
) {
}
