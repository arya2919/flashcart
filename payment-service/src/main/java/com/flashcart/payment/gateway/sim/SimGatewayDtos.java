package com.flashcart.payment.gateway.sim;

import java.time.Instant;
import java.util.UUID;

public final class SimGatewayDtos {

    private SimGatewayDtos() {
    }

    public record SimChargeRequest(
            UUID orderId,
            Long amountCents,
            String currency
    ) {
    }

    public record SimChargeResponse(
            String idempotencyKey,
            String gatewayRef,
            UUID orderId,
            long amountCents,
            String currency,
            String status,
            String failureReason,
            int httpAttempts,
            Instant createdAt,
            Instant updatedAt
    ) {
    }

    public record SimRefundRequest(
            String chargeGatewayRef,
            Long amountCents,
            String currency
    ) {
    }

    public record SimRefundResponse(
            String idempotencyKey,
            String gatewayRefundRef,
            String chargeGatewayRef,
            long amountCents,
            String currency,
            String status,
            String failureReason,
            int httpAttempts,
            Instant createdAt,
            Instant updatedAt
    ) {
    }
}
