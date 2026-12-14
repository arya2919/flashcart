package com.flashcart.payment.api.controller;

import com.flashcart.payment.api.dto.PaymentDtos.ChargePaymentRequest;
import com.flashcart.payment.api.dto.PaymentDtos.PaymentResponse;
import com.flashcart.payment.api.dto.PaymentDtos.RefundResponse;
import com.flashcart.payment.service.PaymentService;
import com.flashcart.payment.service.PaymentService.ChargeCallOutcome;
import com.flashcart.payment.service.PaymentService.RefundCallOutcome;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@RestController
@RequestMapping("/payments")
public class PaymentController {

    public static final String IDEMPOTENCY_KEY_HEADER = "Idempotency-Key";

    private final PaymentService paymentService;

    public PaymentController(PaymentService paymentService) {
        this.paymentService = paymentService;
    }

    @PostMapping
    public ResponseEntity<PaymentResponse> charge(
            @RequestHeader(IDEMPOTENCY_KEY_HEADER) String idempotencyKey,
            @RequestBody ChargePaymentRequest request
    ) {
        ChargeCallOutcome outcome = paymentService.charge(
                request != null ? request.orderId() : null,
                request != null ? request.amountCents() : null,
                request != null ? request.currency() : null,
                idempotencyKey
        );
        return ResponseEntity.status(outcome.httpStatus()).body(outcome.response());
    }

    @PostMapping("/orders/{orderId}/refund")
    public ResponseEntity<RefundResponse> refund(
            @PathVariable("orderId") UUID orderId,
            @RequestHeader(IDEMPOTENCY_KEY_HEADER) String idempotencyKey
    ) {
        RefundCallOutcome outcome = paymentService.refund(orderId, idempotencyKey);
        return ResponseEntity.status(outcome.httpStatus()).body(outcome.response());
    }

    @GetMapping("/orders/{orderId}")
    public ResponseEntity<PaymentResponse> getByOrderId(@PathVariable("orderId") UUID orderId) {
        return ResponseEntity.ok(paymentService.getByOrderId(orderId));
    }
}
