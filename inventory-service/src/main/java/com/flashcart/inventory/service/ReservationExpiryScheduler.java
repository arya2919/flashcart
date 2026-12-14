package com.flashcart.inventory.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(
        name = "flashcart.inventory.expiry.enabled",
        havingValue = "true",
        matchIfMissing = true
)
public class ReservationExpiryScheduler {

    private static final Logger log = LoggerFactory.getLogger(ReservationExpiryScheduler.class);

    private final ReservationExpiryService expiryService;

    public ReservationExpiryScheduler(ReservationExpiryService expiryService) {
        this.expiryService = expiryService;
    }

    @Scheduled(
            fixedDelayString = "${flashcart.inventory.expiry.poll-interval-ms:15000}",
            initialDelayString = "${flashcart.inventory.expiry.initial-delay-ms:15000}"
    )
    public void sweepExpiredReservations() {
        try {
            expiryService.expireDueReservations();
        } catch (RuntimeException ex) {
            log.error("Scheduled reservation expiry sweep failed; uncommitted rows will be retried on next tick", ex);
        }
    }
}
