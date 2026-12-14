package com.flashcart.payment.gateway.sim;

import com.flashcart.payment.gateway.sim.SimGatewayDtos.SimChargeRequest;
import com.flashcart.payment.gateway.sim.SimGatewayDtos.SimChargeResponse;
import com.flashcart.payment.gateway.sim.SimGatewayDtos.SimRefundRequest;
import com.flashcart.payment.gateway.sim.SimGatewayDtos.SimRefundResponse;
import com.flashcart.payment.gateway.sim.SimGatewayRepository.ChargeRow;
import com.flashcart.payment.gateway.sim.SimGatewayRepository.RefundRow;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Locale;
import java.util.UUID;

@Service
@Profile("sim-gateway")
public class SimGatewayService {

    private final SimGatewayRepository repository;
    private final SimGatewayControl control;
    private final SimGatewayMetrics metrics;
    private final TransactionTemplate requiresNewTx;

    public SimGatewayService(
            SimGatewayRepository repository,
            SimGatewayControl control,
            SimGatewayMetrics metrics,
            PlatformTransactionManager transactionManager
    ) {
        this.repository = repository;
        this.control = control;
        this.metrics = metrics;
        TransactionTemplate tt = new TransactionTemplate(transactionManager);
        tt.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.requiresNewTx = tt;
    }

    public ChargeOutcome charge(String rawIdempotencyKey, SimChargeRequest request) {
        String key = validateKey(rawIdempotencyKey);
        if (request == null || request.orderId() == null || request.amountCents() == null || request.amountCents() <= 0) {
            metrics.recordHttpRequest("charge", "invalid_request");
            throw new SimGatewayException(HttpStatus.BAD_REQUEST, "INVALID_PARAMETER", "orderId and positive amountCents are required");
        }
        String currency = validateCurrency(request.currency());
        String fingerprint = sha256("CHARGE|" + request.orderId() + "|" + request.amountCents() + "|" + currency);

        applyConfiguredLatency();

        SimOutcomeMode mode = control.nextModeForKey(key);
        if (mode == SimOutcomeMode.SERVER_ERROR) {
            metrics.recordHttpRequest("charge", "server_error");
            throw new SimGatewayException(
                    HttpStatus.SERVICE_UNAVAILABLE,
                    "GATEWAY_SERVER_ERROR",
                    "Simulated gateway 5xx failure before committing charge"
            );
        }

        // Independent REQUIRES_NEW transaction commits durably BEFORE any simulated response timeout!
        ChargeOutcome outcome = requiresNewTx.execute(tx -> {
            Instant now = Instant.now();
            String status = (mode == SimOutcomeMode.DECLINE) ? "DECLINED" : "CAPTURED";
            String failureReason = (mode == SimOutcomeMode.DECLINE) ? "SIMULATED_CARD_DECLINED" : null;
            String gatewayRef = "gw_chg_" + UUID.randomUUID();

            boolean created = repository.insertChargeIfAbsent(
                    key, gatewayRef, request.orderId(), request.amountCents(),
                    currency, status, failureReason, fingerprint, now
            );
            if (created) {
                return new ChargeOutcome(
                        new SimChargeResponse(key, gatewayRef, request.orderId(), request.amountCents(),
                                currency, status, failureReason, 1, now, now),
                        false
                );
            }

            ChargeRow existing = repository.findChargeByKey(key)
                    .orElseThrow(() -> new IllegalStateException("Charge key vanished after conflict: " + key));
            if (!existing.requestFingerprint().equals(fingerprint)) {
                throw new SimGatewayException(
                        HttpStatus.CONFLICT,
                        "GATEWAY_IDEMPOTENCY_CONFLICT",
                        "Idempotency-Key was already used with a different charge payload"
                );
            }
            ChargeRow updated = repository.incrementChargeHttpAttempts(key, now);
            return new ChargeOutcome(updated.toResponse(), true);
        });

        if (outcome == null) {
            throw new IllegalStateException("Charge transaction returned null");
        }

        // Post-commit metrics: count actual financial operation ONLY for freshly committed rows.
        if (!outcome.replayed()) {
            metrics.recordFinancialOperation("charge", outcome.response().status().toLowerCase(Locale.ROOT));
        }

        if (mode == SimOutcomeMode.CHARGE_BEFORE_TIMEOUT) {
            metrics.recordHttpRequest("charge", "timeout_after_commit");
            sleepMillis(control.timeoutResponseDelayMs());
            throw new SimGatewayException(
                    HttpStatus.GATEWAY_TIMEOUT,
                    "GATEWAY_TIMEOUT",
                    "Simulated response timeout after charge was durably committed"
            );
        }

        metrics.recordHttpRequest("charge", outcome.replayed() ? "replayed" : outcome.response().status().toLowerCase(Locale.ROOT));
        return outcome;
    }

    public SimChargeResponse lookupCharge(String rawIdempotencyKey) {
        String key = validateKey(rawIdempotencyKey);
        SimChargeResponse found = requiresNewTx.execute(tx -> repository.findChargeByKey(key)
                .map(ChargeRow::toResponse)
                .orElse(null));
        if (found == null) {
            metrics.recordHttpRequest("lookup_charge", "not_found");
            throw new SimGatewayException(HttpStatus.NOT_FOUND, "GATEWAY_RECORD_NOT_FOUND", "No gateway charge for key: " + key);
        }
        metrics.recordHttpRequest("lookup_charge", "found");
        return found;
    }

    public RefundOutcome refund(String rawIdempotencyKey, SimRefundRequest request) {
        String key = validateKey(rawIdempotencyKey);
        if (request == null || request.chargeGatewayRef() == null || request.chargeGatewayRef().isBlank()
                || request.amountCents() == null || request.amountCents() <= 0) {
            metrics.recordHttpRequest("refund", "invalid_request");
            throw new SimGatewayException(
                    HttpStatus.BAD_REQUEST,
                    "INVALID_PARAMETER",
                    "chargeGatewayRef and positive amountCents are required"
            );
        }
        String chargeRef = request.chargeGatewayRef().trim();
        String currency = validateCurrency(request.currency());
        String fingerprint = sha256("REFUND|" + chargeRef + "|" + request.amountCents() + "|" + currency);

        applyConfiguredLatency();

        SimOutcomeMode mode = control.nextModeForKey(key);
        if (mode == SimOutcomeMode.SERVER_ERROR) {
            metrics.recordHttpRequest("refund", "server_error");
            throw new SimGatewayException(
                    HttpStatus.SERVICE_UNAVAILABLE,
                    "GATEWAY_SERVER_ERROR",
                    "Simulated gateway 5xx failure before committing refund"
            );
        }

        RefundOutcome outcome = requiresNewTx.execute(tx -> {
            Instant now = Instant.now();
            ChargeRow targetCharge = repository.findChargeByGatewayRef(chargeRef)
                    .orElseThrow(() -> new SimGatewayException(
                            HttpStatus.UNPROCESSABLE_ENTITY,
                            "CHARGE_NOT_FOUND",
                            "Unknown chargeGatewayRef: " + chargeRef
                    ));
            if (!"CAPTURED".equals(targetCharge.status())) {
                throw new SimGatewayException(
                        HttpStatus.UNPROCESSABLE_ENTITY,
                        "CHARGE_NOT_CAPTURED",
                        "Cannot refund a charge in status: " + targetCharge.status()
                );
            }
            if (!targetCharge.currency().equals(currency) || request.amountCents() > targetCharge.amountCents()) {
                throw new SimGatewayException(
                        HttpStatus.UNPROCESSABLE_ENTITY,
                        "INVALID_REFUND_AMOUNT",
                        "Refund amount/currency does not match captured charge"
                );
            }

            String status = (mode == SimOutcomeMode.DECLINE) ? "FAILED" : "COMPLETED";
            String failureReason = (mode == SimOutcomeMode.DECLINE) ? "SIMULATED_REFUND_REJECTED" : null;
            String refundRef = "gw_ref_" + UUID.randomUUID();

            boolean created = repository.insertRefundIfAbsent(
                    key, refundRef, chargeRef, request.amountCents(),
                    currency, status, failureReason, fingerprint, now
            );
            if (created) {
                return new RefundOutcome(
                        new SimRefundResponse(key, refundRef, chargeRef, request.amountCents(),
                                currency, status, failureReason, 1, now, now),
                        false
                );
            }

            RefundRow existing = repository.findRefundByKey(key)
                    .orElseThrow(() -> new IllegalStateException("Refund key vanished after conflict: " + key));
            if (!existing.requestFingerprint().equals(fingerprint)) {
                throw new SimGatewayException(
                        HttpStatus.CONFLICT,
                        "GATEWAY_IDEMPOTENCY_CONFLICT",
                        "Idempotency-Key was already used with a different refund payload"
                );
            }
            RefundRow updated = repository.incrementRefundHttpAttempts(key, now);
            return new RefundOutcome(updated.toResponse(), true);
        });

        if (outcome == null) {
            throw new IllegalStateException("Refund transaction returned null");
        }

        if (!outcome.replayed()) {
            metrics.recordFinancialOperation("refund", outcome.response().status().toLowerCase(Locale.ROOT));
        }

        if (mode == SimOutcomeMode.CHARGE_BEFORE_TIMEOUT) {
            metrics.recordHttpRequest("refund", "timeout_after_commit");
            sleepMillis(control.timeoutResponseDelayMs());
            throw new SimGatewayException(
                    HttpStatus.GATEWAY_TIMEOUT,
                    "GATEWAY_TIMEOUT",
                    "Simulated response timeout after refund was durably committed"
            );
        }

        metrics.recordHttpRequest("refund", outcome.replayed() ? "replayed" : outcome.response().status().toLowerCase(Locale.ROOT));
        return outcome;
    }

    public SimRefundResponse lookupRefund(String rawIdempotencyKey) {
        String key = validateKey(rawIdempotencyKey);
        SimRefundResponse found = requiresNewTx.execute(tx -> repository.findRefundByKey(key)
                .map(RefundRow::toResponse)
                .orElse(null));
        if (found == null) {
            metrics.recordHttpRequest("lookup_refund", "not_found");
            throw new SimGatewayException(HttpStatus.NOT_FOUND, "GATEWAY_RECORD_NOT_FOUND", "No gateway refund for key: " + key);
        }
        metrics.recordHttpRequest("lookup_refund", "found");
        return found;
    }

    private void applyConfiguredLatency() {
        sleepMillis(control.sampleLatencyMs());
    }

    private static void sleepMillis(long ms) {
        if (ms <= 0) {
            return;
        }
        try {
            Thread.sleep(ms);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }

    private static String validateKey(String rawKey) {
        if (rawKey == null || rawKey.isBlank()) {
            throw new SimGatewayException(HttpStatus.BAD_REQUEST, "MISSING_IDEMPOTENCY_KEY", "Idempotency-Key is required");
        }
        String trimmed = rawKey.trim();
        if (trimmed.length() > 128 || trimmed.chars().anyMatch(Character::isWhitespace)) {
            throw new SimGatewayException(HttpStatus.BAD_REQUEST, "INVALID_IDEMPOTENCY_KEY", "Idempotency-Key must be 1..128 non-whitespace characters");
        }
        return trimmed;
    }

    private static String validateCurrency(String rawCurrency) {
        if (rawCurrency == null || rawCurrency.isBlank()) {
            throw new SimGatewayException(HttpStatus.BAD_REQUEST, "INVALID_PARAMETER", "currency is required");
        }
        String upper = rawCurrency.trim().toUpperCase(Locale.ROOT);
        if (!upper.matches("^[A-Z]{3}$")) {
            throw new SimGatewayException(HttpStatus.BAD_REQUEST, "INVALID_PARAMETER", "currency must be a 3-letter ISO-4217 code");
        }
        return upper;
    }

    private static String sha256(String input) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(input.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 unavailable", ex);
        }
    }

    public record ChargeOutcome(SimChargeResponse response, boolean replayed) {
    }

    public record RefundOutcome(SimRefundResponse response, boolean replayed) {
    }
}
