package com.flashcart.order.saga;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(
        name = "flashcart.order.saga.watchdog-enabled",
        havingValue = "true",
        matchIfMissing = true
)
public class SagaWatchdogScheduler {

    private static final Logger log = LoggerFactory.getLogger(SagaWatchdogScheduler.class);

    private final SagaWatchdogService watchdogService;

    public SagaWatchdogScheduler(SagaWatchdogService watchdogService) {
        this.watchdogService = watchdogService;
    }

    @Scheduled(
            fixedDelayString = "${flashcart.order.saga.poll-interval-ms:10000}",
            initialDelayString = "${flashcart.order.saga.initial-delay-ms:10000}"
    )
    public void pollTimedOutSagas() {
        try {
            watchdogService.processTimedOutBatch();
        } catch (RuntimeException ex) {
            log.error("Saga watchdog poll failed; timed-out sagas will be retried on next tick", ex);
        }
    }
}
