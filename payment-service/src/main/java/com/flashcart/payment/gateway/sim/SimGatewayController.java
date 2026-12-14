package com.flashcart.payment.gateway.sim;

import com.flashcart.payment.gateway.sim.SimGatewayDtos.SimChargeRequest;
import com.flashcart.payment.gateway.sim.SimGatewayDtos.SimChargeResponse;
import com.flashcart.payment.gateway.sim.SimGatewayDtos.SimRefundRequest;
import com.flashcart.payment.gateway.sim.SimGatewayDtos.SimRefundResponse;
import com.flashcart.payment.gateway.sim.SimGatewayService.ChargeOutcome;
import com.flashcart.payment.gateway.sim.SimGatewayService.RefundOutcome;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

@RestController
@Profile("sim-gateway")
@RequestMapping("/sim-gateway")
public class SimGatewayController {

    public static final String IDEMPOTENCY_KEY_HEADER = "Idempotency-Key";
    public static final String ADMIN_TOKEN_HEADER = "X-Admin-Token";

    private final SimGatewayService service;
    private final SimGatewayControl control;
    private final SimGatewayProperties properties;

    public SimGatewayController(
            SimGatewayService service,
            SimGatewayControl control,
            SimGatewayProperties properties
    ) {
        this.service = service;
        this.control = control;
        this.properties = properties;
    }

    @PostMapping("/charges")
    public ResponseEntity<SimChargeResponse> charge(
            @RequestHeader(IDEMPOTENCY_KEY_HEADER) String idempotencyKey,
            @RequestBody SimChargeRequest request
    ) {
        ChargeOutcome outcome = service.charge(idempotencyKey, request);
        HttpStatus status = outcome.replayed() ? HttpStatus.OK : HttpStatus.CREATED;
        return ResponseEntity.status(status).body(outcome.response());
    }

    @GetMapping("/charges/by-key/{idempotencyKey}")
    public ResponseEntity<SimChargeResponse> lookupCharge(@PathVariable("idempotencyKey") String idempotencyKey) {
        return ResponseEntity.ok(service.lookupCharge(idempotencyKey));
    }

    @PostMapping("/refunds")
    public ResponseEntity<SimRefundResponse> refund(
            @RequestHeader(IDEMPOTENCY_KEY_HEADER) String idempotencyKey,
            @RequestBody SimRefundRequest request
    ) {
        RefundOutcome outcome = service.refund(idempotencyKey, request);
        HttpStatus status = outcome.replayed() ? HttpStatus.OK : HttpStatus.CREATED;
        return ResponseEntity.status(status).body(outcome.response());
    }

    @GetMapping("/refunds/by-key/{idempotencyKey}")
    public ResponseEntity<SimRefundResponse> lookupRefund(@PathVariable("idempotencyKey") String idempotencyKey) {
        return ResponseEntity.ok(service.lookupRefund(idempotencyKey));
    }

    @PostMapping("/admin/mode")
    public ResponseEntity<SimModeResponse> setDefaultMode(
            @RequestHeader(value = ADMIN_TOKEN_HEADER, required = false) String providedToken,
            @RequestBody SimModeRequest request
    ) {
        verifySimAdminToken(providedToken);
        if (request == null || request.mode() == null) {
            throw new SimGatewayException(HttpStatus.BAD_REQUEST, "INVALID_SIM_MODE", "mode is required");
        }
        control.setDefaultMode(request.mode());
        return ResponseEntity.ok(new SimModeResponse(request.mode()));
    }

    private void verifySimAdminToken(String providedToken) {
        String configured = properties.adminToken();
        if (configured == null || configured.isBlank()) {
            throw new SimGatewayException(
                    HttpStatus.SERVICE_UNAVAILABLE,
                    "SIM_ADMIN_AUTH_UNCONFIGURED",
                    "PAYMENT_SIM_ADMIN_TOKEN is not configured; simulation admin control is fail-closed"
            );
        }
        if (providedToken == null || !MessageDigest.isEqual(
                configured.getBytes(StandardCharsets.UTF_8),
                providedToken.getBytes(StandardCharsets.UTF_8)
        )) {
            throw new SimGatewayException(
                    HttpStatus.UNAUTHORIZED,
                    "UNAUTHORIZED",
                    "Missing or invalid X-Admin-Token"
            );
        }
    }

    public record SimModeRequest(SimOutcomeMode mode) {
    }

    public record SimModeResponse(SimOutcomeMode mode) {
    }
}
