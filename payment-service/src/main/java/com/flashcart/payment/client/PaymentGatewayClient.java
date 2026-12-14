package com.flashcart.payment.client;

import com.flashcart.payment.config.PaymentProperties;
import com.flashcart.payment.gateway.sim.SimGatewayDtos.SimChargeRequest;
import com.flashcart.payment.gateway.sim.SimGatewayDtos.SimChargeResponse;
import com.flashcart.payment.gateway.sim.SimGatewayDtos.SimRefundRequest;
import com.flashcart.payment.gateway.sim.SimGatewayDtos.SimRefundResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

@Component
public class PaymentGatewayClient {

    private static final Logger log = LoggerFactory.getLogger(PaymentGatewayClient.class);

    private final RestClient restClient;
    private final AtomicReference<String> baseUrl;

    public PaymentGatewayClient(RestClient.Builder restClientBuilder, PaymentProperties properties) {
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(Duration.ofMillis(properties.gateway().connectTimeoutMs()));
        factory.setReadTimeout(Duration.ofMillis(properties.gateway().readTimeoutMs()));
        this.restClient = restClientBuilder
                .requestFactory(factory)
                .build();
        this.baseUrl = new AtomicReference<>(stripTrailingSlash(properties.gateway().baseUrl()));
    }

    public void overrideBaseUrl(String newBaseUrl) {
        this.baseUrl.set(stripTrailingSlash(newBaseUrl));
    }

    public GatewayChargeResult charge(String gatewayIdempotencyKey, UUID orderId, long amountCents, String currency) {
        try {
            SimChargeResponse body = restClient.post()
                    .uri(baseUrl.get() + "/charges")
                    .contentType(MediaType.APPLICATION_JSON)
                    .header("Idempotency-Key", gatewayIdempotencyKey)
                    .body(new SimChargeRequest(orderId, amountCents, currency))
                    .retrieve()
                    .body(SimChargeResponse.class);
            if (body == null || body.status() == null) {
                return GatewayChargeResult.unknown("Empty gateway charge response");
            }
            if ("CAPTURED".equalsIgnoreCase(body.status())) {
                return GatewayChargeResult.captured(body.gatewayRef());
            }
            if ("DECLINED".equalsIgnoreCase(body.status())) {
                return GatewayChargeResult.declined(body.gatewayRef(), body.failureReason());
            }
            return GatewayChargeResult.unknown("Unrecognized gateway charge status: " + body.status());
        } catch (RestClientException ex) {
            log.warn("Ambiguous gateway charge outcome for key={}: {}", gatewayIdempotencyKey, ex.getMessage());
            return GatewayChargeResult.unknown(ex.getClass().getSimpleName() + ": " + ex.getMessage());
        }
    }

    public GatewayLookupResult lookupCharge(String gatewayIdempotencyKey) {
        try {
            SimChargeResponse body = restClient.get()
                    .uri(baseUrl.get() + "/charges/by-key/{key}", gatewayIdempotencyKey)
                    .retrieve()
                    .body(SimChargeResponse.class);
            if (body == null || body.status() == null) {
                return GatewayLookupResult.unavailable("Empty lookup response");
            }
            if ("CAPTURED".equalsIgnoreCase(body.status())) {
                return GatewayLookupResult.captured(body.gatewayRef());
            }
            if ("DECLINED".equalsIgnoreCase(body.status())) {
                return GatewayLookupResult.declined(body.gatewayRef(), body.failureReason());
            }
            return GatewayLookupResult.unavailable("Unrecognized lookup status: " + body.status());
        } catch (HttpClientErrorException.NotFound ex) {
            return GatewayLookupResult.notFound();
        } catch (RestClientException ex) {
            log.warn("Gateway charge lookup failed for key={}: {}", gatewayIdempotencyKey, ex.getMessage());
            return GatewayLookupResult.unavailable(ex.getClass().getSimpleName() + ": " + ex.getMessage());
        }
    }

    public GatewayRefundResult refund(
            String gatewayIdempotencyKey,
            String chargeGatewayRef,
            long amountCents,
            String currency
    ) {
        try {
            SimRefundResponse body = restClient.post()
                    .uri(baseUrl.get() + "/refunds")
                    .contentType(MediaType.APPLICATION_JSON)
                    .header("Idempotency-Key", gatewayIdempotencyKey)
                    .body(new SimRefundRequest(chargeGatewayRef, amountCents, currency))
                    .retrieve()
                    .body(SimRefundResponse.class);
            if (body == null || body.status() == null) {
                return GatewayRefundResult.unknown("Empty gateway refund response");
            }
            if ("COMPLETED".equalsIgnoreCase(body.status())) {
                return GatewayRefundResult.completed(body.gatewayRefundRef());
            }
            if ("FAILED".equalsIgnoreCase(body.status())) {
                return GatewayRefundResult.failed(body.gatewayRefundRef(), body.failureReason());
            }
            return GatewayRefundResult.unknown("Unrecognized gateway refund status: " + body.status());
        } catch (RestClientException ex) {
            log.warn("Ambiguous gateway refund outcome for key={}: {}", gatewayIdempotencyKey, ex.getMessage());
            return GatewayRefundResult.unknown(ex.getClass().getSimpleName() + ": " + ex.getMessage());
        }
    }

    public GatewayRefundLookupResult lookupRefund(String gatewayIdempotencyKey) {
        try {
            SimRefundResponse body = restClient.get()
                    .uri(baseUrl.get() + "/refunds/by-key/{key}", gatewayIdempotencyKey)
                    .retrieve()
                    .body(SimRefundResponse.class);
            if (body == null || body.status() == null) {
                return GatewayRefundLookupResult.unavailable("Empty refund lookup response");
            }
            if ("COMPLETED".equalsIgnoreCase(body.status())) {
                return GatewayRefundLookupResult.completed(body.gatewayRefundRef());
            }
            if ("FAILED".equalsIgnoreCase(body.status())) {
                return GatewayRefundLookupResult.failed(body.gatewayRefundRef(), body.failureReason());
            }
            return GatewayRefundLookupResult.unavailable("Unrecognized refund lookup status: " + body.status());
        } catch (HttpClientErrorException.NotFound ex) {
            return GatewayRefundLookupResult.notFound();
        } catch (RestClientException ex) {
            log.warn("Gateway refund lookup failed for key={}: {}", gatewayIdempotencyKey, ex.getMessage());
            return GatewayRefundLookupResult.unavailable(ex.getClass().getSimpleName() + ": " + ex.getMessage());
        }
    }

    private static String stripTrailingSlash(String url) {
        return url.endsWith("/") ? url.substring(0, url.length() - 1) : url;
    }

    public enum ChargeOutcomeType { CAPTURED, DECLINED, UNKNOWN }

    public record GatewayChargeResult(ChargeOutcomeType type, String gatewayRef, String reason) {
        static GatewayChargeResult captured(String ref) { return new GatewayChargeResult(ChargeOutcomeType.CAPTURED, ref, null); }
        static GatewayChargeResult declined(String ref, String reason) { return new GatewayChargeResult(ChargeOutcomeType.DECLINED, ref, reason); }
        static GatewayChargeResult unknown(String reason) { return new GatewayChargeResult(ChargeOutcomeType.UNKNOWN, null, reason); }
    }

    public enum LookupType { CAPTURED, DECLINED, NOT_FOUND, UNAVAILABLE }

    public record GatewayLookupResult(LookupType type, String gatewayRef, String reason) {
        static GatewayLookupResult captured(String ref) { return new GatewayLookupResult(LookupType.CAPTURED, ref, null); }
        static GatewayLookupResult declined(String ref, String reason) { return new GatewayLookupResult(LookupType.DECLINED, ref, reason); }
        static GatewayLookupResult notFound() { return new GatewayLookupResult(LookupType.NOT_FOUND, null, null); }
        static GatewayLookupResult unavailable(String reason) { return new GatewayLookupResult(LookupType.UNAVAILABLE, null, reason); }
    }

    public enum RefundOutcomeType { COMPLETED, FAILED, UNKNOWN }

    public record GatewayRefundResult(RefundOutcomeType type, String gatewayRefundRef, String reason) {
        static GatewayRefundResult completed(String ref) { return new GatewayRefundResult(RefundOutcomeType.COMPLETED, ref, null); }
        static GatewayRefundResult failed(String ref, String reason) { return new GatewayRefundResult(RefundOutcomeType.FAILED, ref, reason); }
        static GatewayRefundResult unknown(String reason) { return new GatewayRefundResult(RefundOutcomeType.UNKNOWN, null, reason); }
    }

    public enum RefundLookupType { COMPLETED, FAILED, NOT_FOUND, UNAVAILABLE }

    public record GatewayRefundLookupResult(RefundLookupType type, String gatewayRefundRef, String reason) {
        static GatewayRefundLookupResult completed(String ref) { return new GatewayRefundLookupResult(RefundLookupType.COMPLETED, ref, null); }
        static GatewayRefundLookupResult failed(String ref, String reason) { return new GatewayRefundLookupResult(RefundLookupType.FAILED, ref, reason); }
        static GatewayRefundLookupResult notFound() { return new GatewayRefundLookupResult(RefundLookupType.NOT_FOUND, null, null); }
        static GatewayRefundLookupResult unavailable(String reason) { return new GatewayRefundLookupResult(RefundLookupType.UNAVAILABLE, null, reason); }
    }
}
