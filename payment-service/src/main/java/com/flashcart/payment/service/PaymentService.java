package com.flashcart.payment.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.common.event.EventEnvelope;
import com.flashcart.payment.api.dto.PaymentDtos.PaymentResponse;
import com.flashcart.payment.api.dto.PaymentDtos.RefundResponse;
import com.flashcart.payment.api.error.PaymentException;
import com.flashcart.payment.client.PaymentGatewayClient;
import com.flashcart.payment.client.PaymentGatewayClient.GatewayChargeResult;
import com.flashcart.payment.client.PaymentGatewayClient.GatewayRefundResult;
import com.flashcart.payment.domain.PaymentStatus;
import com.flashcart.payment.domain.RefundStatus;
import com.flashcart.payment.event.PaymentEventPayload;
import com.flashcart.payment.metrics.PaymentMetrics;
import com.flashcart.payment.repository.PaymentJdbcRepository;
import com.flashcart.payment.repository.PaymentJdbcRepository.PaymentRow;
import com.flashcart.payment.repository.PaymentJdbcRepository.RefundRow;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.UUID;

@Service
public class PaymentService {

    private final PaymentJdbcRepository repository;
    private final PaymentGatewayClient gatewayClient;
    private final TransactionTemplate transactionTemplate;
    private final ObjectMapper objectMapper;
    private final PaymentMetrics metrics;
    private final Clock clock;

    public PaymentService(
            PaymentJdbcRepository repository,
            PaymentGatewayClient gatewayClient,
            PlatformTransactionManager transactionManager,
            ObjectMapper objectMapper,
            PaymentMetrics metrics,
            Clock clock
    ) {
        this.repository = repository;
        this.gatewayClient = gatewayClient;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
        this.objectMapper = objectMapper;
        this.metrics = metrics;
        this.clock = clock;
    }

    public ChargeCallOutcome charge(UUID orderId, Long amountCents, String rawCurrency, String rawIdempotencyKey) {
        return charge(orderId, amountCents, rawCurrency, rawIdempotencyKey, true);
    }

    public ChargeCallOutcome charge(
            UUID orderId,
            Long amountCents,
            String rawCurrency,
            String rawIdempotencyKey,
            boolean emitDirectOutbox
    ) {
        if (orderId == null || amountCents == null || amountCents <= 0) {
            metrics.recordChargeResult("error");
            throw new PaymentException(HttpStatus.BAD_REQUEST, "INVALID_PARAMETER", "orderId and positive amountCents are required");
        }
        String currency = validateCurrency(rawCurrency);
        String idempotencyKey = validateKey(rawIdempotencyKey);
        String fingerprint = sha256("CHARGE|" + orderId + "|" + amountCents + "|" + currency);
        String gatewayKey = "charge:" + orderId;

        // Tx1: Atomically claim one payment per order and persist stable gateway key BEFORE calling gateway.
        ClaimResult claim = transactionTemplate.execute(tx -> {
            Instant now = Instant.now(clock);
            UUID paymentId = UUID.randomUUID();
            boolean inserted = repository.insertInitiatedPayment(
                    paymentId, orderId, amountCents, currency, gatewayKey, idempotencyKey, fingerprint, now
            );
            if (inserted) {
                PaymentRow row = new PaymentRow(
                        paymentId, orderId, amountCents, currency, PaymentStatus.INITIATED,
                        null, gatewayKey, idempotencyKey, fingerprint, 0, null, null, 0L, now, now
                );
                return new ClaimResult(row, true);
            }

            List<PaymentRow> conflicts = repository.findByOrderIdOrIdempotencyKey(orderId, idempotencyKey);
            if (conflicts.size() == 1) {
                PaymentRow existing = conflicts.getFirst();
                if (existing.orderId().equals(orderId)
                        && existing.idempotencyKey().equals(idempotencyKey)
                        && existing.requestFingerprint().equals(fingerprint)) {
                    return new ClaimResult(existing, false);
                }
                if (existing.orderId().equals(orderId) && !existing.idempotencyKey().equals(idempotencyKey)) {
                    throw new PaymentException(
                            HttpStatus.CONFLICT,
                            "ORDER_PAYMENT_ALREADY_EXISTS",
                            "A payment already exists for orderId=" + orderId + " under a different Idempotency-Key"
                    );
                }
            }
            throw new PaymentException(
                    HttpStatus.CONFLICT,
                    "IDEMPOTENCY_CONFLICT",
                    "Idempotency-Key or orderId was already used with a different payment payload"
            );
        });

        if (claim == null) {
            throw new IllegalStateException("Payment claim transaction returned null");
        }

        // Duplicate/concurrent retry intercepted before gateway call!
        if (!claim.claimedFresh()) {
            metrics.recordDuplicatePrevented();
            metrics.recordChargeResult("replayed");
            HttpStatus status = (claim.row().status() == PaymentStatus.INITIATED
                    || claim.row().status() == PaymentStatus.UNKNOWN)
                    ? HttpStatus.ACCEPTED
                    : HttpStatus.OK;
            return new ChargeCallOutcome(claim.row().toResponse(), status);
        }

        PaymentRow initiated = claim.row();

        // External HTTP gateway call strictly OUTSIDE any PostgreSQL transaction!
        GatewayChargeResult gwResult = gatewayClient.charge(
                initiated.gatewayIdempotencyKey(), initiated.orderId(), initiated.amountCents(), initiated.currency()
        );

        // Tx2: Optimistically persist resolved outcome + atomic outbox event.
        PaymentRow updated = transactionTemplate.execute(tx -> {
            Instant now = Instant.now(clock);
            PaymentStatus targetStatus = switch (gwResult.type()) {
                case CAPTURED -> PaymentStatus.CAPTURED;
                case DECLINED -> PaymentStatus.DECLINED;
                case UNKNOWN -> PaymentStatus.UNKNOWN;
            };
            initiated.status().assertCanTransitionTo(targetStatus);

            int rows = repository.updatePaymentOutcome(
                    initiated.id(), initiated.version(), targetStatus,
                    gwResult.gatewayRef(), gwResult.reason(), now
            );
            if (rows == 1 && emitDirectOutbox) {
                long newVersion = initiated.version() + 1;
                if (targetStatus == PaymentStatus.CAPTURED || targetStatus == PaymentStatus.DECLINED) {
                    String eventType = targetStatus == PaymentStatus.CAPTURED ? "PaymentCaptured" : "PaymentDeclined";
                    writeOutboxEvent(
                            initiated.id(), initiated.orderId(), initiated.amountCents(), initiated.currency(),
                            targetStatus, gwResult.gatewayRef(), gwResult.reason(), newVersion, eventType, now
                    );
                }
            }
            return repository.findById(initiated.id())
                    .orElseThrow(() -> new IllegalStateException("Payment vanished after Tx2: " + initiated.id()));
        });

        if (updated == null) {
            throw new IllegalStateException("Payment Tx2 returned null");
        }

        metrics.recordChargeResult(updated.status().name().toLowerCase(Locale.ROOT));
        HttpStatus httpStatus = (updated.status() == PaymentStatus.UNKNOWN || updated.status() == PaymentStatus.INITIATED)
                ? HttpStatus.ACCEPTED
                : HttpStatus.CREATED;
        return new ChargeCallOutcome(updated.toResponse(), httpStatus);
    }

    public RefundCallOutcome refund(UUID orderId, String rawIdempotencyKey) {
        return refund(orderId, rawIdempotencyKey, true);
    }

    public RefundCallOutcome refund(UUID orderId, String rawIdempotencyKey, boolean emitDirectOutbox) {
        if (orderId == null) {
            throw new PaymentException(HttpStatus.BAD_REQUEST, "INVALID_PARAMETER", "orderId is required");
        }
        String idempotencyKey = validateKey(rawIdempotencyKey);

        // Tx1: Validate payment state and atomically claim refund intent BEFORE calling gateway.
        RefundClaimResult claim = transactionTemplate.execute(tx -> {
            Instant now = Instant.now(clock);
            PaymentRow payment = repository.findByOrderId(orderId)
                    .orElseThrow(() -> new PaymentException(
                            HttpStatus.NOT_FOUND, "PAYMENT_NOT_FOUND", "No payment found for orderId=" + orderId
                    ));
            String fingerprint = sha256("REFUND|" + payment.id() + "|" + payment.amountCents() + "|" + payment.currency());
            String gatewayKey = "refund:" + payment.id();

            List<RefundRow> existingRefunds = repository.findRefundByOrderOrKey(orderId, idempotencyKey);
            if (!existingRefunds.isEmpty()) {
                if (existingRefunds.size() == 1) {
                    RefundRow existing = existingRefunds.getFirst();
                    if (existing.orderId().equals(orderId)
                            && existing.idempotencyKey().equals(idempotencyKey)
                            && existing.requestFingerprint().equals(fingerprint)) {
                        return new RefundClaimResult(payment, existing, false);
                    }
                }
                throw new PaymentException(
                        HttpStatus.CONFLICT,
                        "IDEMPOTENCY_CONFLICT",
                        "Refund Idempotency-Key or orderId conflicts with an existing refund record"
                );
            }

            if (payment.status() != PaymentStatus.CAPTURED) {
                throw new PaymentException(
                        HttpStatus.CONFLICT,
                        "INVALID_PAYMENT_STATE",
                        "Cannot refund payment in status " + payment.status()
                );
            }

            UUID refundId = UUID.randomUUID();
            boolean inserted = repository.insertInitiatedRefund(
                    refundId, payment.id(), orderId, payment.amountCents(), payment.currency(),
                    idempotencyKey, gatewayKey, fingerprint, now
            );
            if (inserted) {
                RefundRow row = new RefundRow(
                        refundId, payment.id(), orderId, payment.amountCents(), payment.currency(),
                        RefundStatus.INITIATED, idempotencyKey, gatewayKey, null, fingerprint,
                        0, null, null, 0L, now, now
                );
                return new RefundClaimResult(payment, row, true);
            }

            List<RefundRow> afterConflict = repository.findRefundByOrderOrKey(orderId, idempotencyKey);
            if (afterConflict.size() == 1
                    && afterConflict.getFirst().orderId().equals(orderId)
                    && afterConflict.getFirst().idempotencyKey().equals(idempotencyKey)
                    && afterConflict.getFirst().requestFingerprint().equals(fingerprint)) {
                return new RefundClaimResult(payment, afterConflict.getFirst(), false);
            }
            throw new PaymentException(
                    HttpStatus.CONFLICT,
                    "IDEMPOTENCY_CONFLICT",
                    "Refund Idempotency-Key or orderId conflicts with an existing refund record"
            );
        });

        if (claim == null) {
            throw new IllegalStateException("Refund claim transaction returned null");
        }

        if (!claim.claimedFresh()) {
            metrics.recordDuplicatePrevented();
            HttpStatus status = (claim.refund().status() == RefundStatus.INITIATED
                    || claim.refund().status() == RefundStatus.UNKNOWN)
                    ? HttpStatus.ACCEPTED
                    : HttpStatus.OK;
            return new RefundCallOutcome(claim.refund().toResponse(), status);
        }

        PaymentRow payment = claim.payment();
        RefundRow initiated = claim.refund();

        // External HTTP gateway refund call strictly OUTSIDE any PostgreSQL transaction!
        GatewayRefundResult gwResult = gatewayClient.refund(
                initiated.gatewayIdempotencyKey(), payment.gatewayRef(), payment.amountCents(), payment.currency()
        );

        // Tx2: Persist refund outcome; on COMPLETED atomically transition payment CAPTURED -> REFUNDED + PaymentRefunded outbox event.
        RefundRow updated = transactionTemplate.execute(tx -> {
            Instant now = Instant.now(clock);
            RefundStatus targetRefundStatus = switch (gwResult.type()) {
                case COMPLETED -> RefundStatus.COMPLETED;
                case FAILED -> RefundStatus.FAILED;
                case UNKNOWN -> RefundStatus.UNKNOWN;
            };
            int refundUpdated = repository.updateRefundOutcome(
                    initiated.id(), initiated.version(), targetRefundStatus,
                    gwResult.gatewayRefundRef(), gwResult.reason(), now
            );
            if (refundUpdated == 1 && targetRefundStatus == RefundStatus.COMPLETED) {
                PaymentRow currentPayment = repository.findById(payment.id())
                        .orElseThrow(() -> new IllegalStateException("Payment missing during refund Tx2"));
                if (currentPayment.status() == PaymentStatus.CAPTURED) {
                    currentPayment.status().assertCanTransitionTo(PaymentStatus.REFUNDED);
                    int payUpdated = repository.updatePaymentOutcome(
                            currentPayment.id(), currentPayment.version(), PaymentStatus.REFUNDED,
                            currentPayment.gatewayRef(), null, now
                    );
                    if (payUpdated == 1 && emitDirectOutbox) {
                        writeOutboxEvent(
                                currentPayment.id(), currentPayment.orderId(), currentPayment.amountCents(),
                                currentPayment.currency(), PaymentStatus.REFUNDED,
                                gwResult.gatewayRefundRef(), null, currentPayment.version() + 1,
                                "PaymentRefunded", now
                        );
                    }
                }
            }
            return repository.findRefundByOrderOrKey(orderId, idempotencyKey).getFirst();
        });

        HttpStatus status = (updated.status() == RefundStatus.UNKNOWN || updated.status() == RefundStatus.INITIATED)
                ? HttpStatus.ACCEPTED
                : HttpStatus.OK;
        return new RefundCallOutcome(updated.toResponse(), status);
    }

    public PaymentResponse getByOrderId(UUID orderId) {
        if (orderId == null) {
            throw new PaymentException(HttpStatus.BAD_REQUEST, "INVALID_PARAMETER", "orderId is required");
        }
        return repository.findByOrderId(orderId)
                .map(PaymentRow::toResponse)
                .orElseThrow(() -> new PaymentException(
                        HttpStatus.NOT_FOUND, "PAYMENT_NOT_FOUND", "No payment found for orderId=" + orderId
                ));
    }

    void writeOutboxEvent(
            UUID paymentId,
            UUID orderId,
            long amountCents,
            String currency,
            PaymentStatus status,
            String gatewayRef,
            String failureReason,
            long version,
            String eventType,
            Instant now
    ) {
        UUID eventId = UUID.randomUUID();
        PaymentEventPayload payload = new PaymentEventPayload(
                paymentId, orderId, amountCents, currency, status, gatewayRef, failureReason, version
        );
        EventEnvelope<PaymentEventPayload> envelope = new EventEnvelope<>(
                eventId, eventType, "payment-service", now, payload
        );
        try {
            String json = objectMapper.writeValueAsString(envelope);
            repository.insertOutboxEvent(eventId, "Payment", orderId, eventType, json, now);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize " + eventType + " outbox envelope", ex);
        }
    }

    private static String validateCurrency(String rawCurrency) {
        if (rawCurrency == null || rawCurrency.isBlank()) {
            throw new PaymentException(HttpStatus.BAD_REQUEST, "INVALID_PARAMETER", "currency is required");
        }
        String upper = rawCurrency.trim().toUpperCase(Locale.ROOT);
        if (!upper.matches("^[A-Z]{3}$")) {
            throw new PaymentException(HttpStatus.BAD_REQUEST, "INVALID_PARAMETER", "currency must be a 3-letter ISO-4217 code");
        }
        return upper;
    }

    private static String validateKey(String rawKey) {
        if (rawKey == null || rawKey.isBlank()) {
            throw new PaymentException(HttpStatus.BAD_REQUEST, "MISSING_IDEMPOTENCY_KEY", "Idempotency-Key header is required");
        }
        String trimmed = rawKey.trim();
        if (trimmed.length() > 128 || trimmed.chars().anyMatch(Character::isWhitespace)) {
            throw new PaymentException(HttpStatus.BAD_REQUEST, "INVALID_IDEMPOTENCY_KEY", "Idempotency-Key must be 1..128 non-whitespace characters");
        }
        return trimmed;
    }

    private static String sha256(String input) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(input.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 unavailable", ex);
        }
    }

    private record ClaimResult(PaymentRow row, boolean claimedFresh) {
    }

    private record RefundClaimResult(PaymentRow payment, RefundRow refund, boolean claimedFresh) {
    }

    public record ChargeCallOutcome(PaymentResponse response, HttpStatus httpStatus) {
    }

    public record RefundCallOutcome(RefundResponse response, HttpStatus httpStatus) {
    }
}
