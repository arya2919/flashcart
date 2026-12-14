package com.flashcart.payment.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(
        name = "flashcart.payment.reconciliation.enabled",
        havingValue = "true",
        matchIfMissing = true
)
public class PaymentReconciliationScheduler {

    private static final Logger log = LoggerFactory.getLogger(PaymentReconciliationScheduler.class);

    private final PaymentReconciliationService reconciliationService;

    public PaymentReconciliationScheduler(PaymentReconciliationService reconciliationService) {
        this.reconciliationService = reconciliationService;
    }

    @Scheduled(
            fixedDelayString = "${flashcart.payment.reconciliation.poll-interval-ms:15000}",
            initialDelayString = "${flashcart.payment.reconciliation.initial-delay-ms:15000}"
    )
    public void runReconciliation() {
        try {
            reconciliationService.reconcileDue();
        } catch (RuntimeException ex) {
            log.error("Payment reconciliation tick failed; remaining records will retry on next tick", ex);
        }
    }
}
