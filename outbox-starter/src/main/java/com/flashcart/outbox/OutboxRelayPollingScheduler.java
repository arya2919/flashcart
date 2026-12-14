package com.flashcart.outbox;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;

public class OutboxRelayPollingScheduler {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelayPollingScheduler.class);

    private final OutboxRelayProcessor processor;

    public OutboxRelayPollingScheduler(OutboxRelayProcessor processor) {
        this.processor = processor;
    }

    @Scheduled(
            fixedDelayString = "${flashcart.outbox.relay.poll-interval-ms:1000}",
            initialDelayString = "${flashcart.outbox.relay.initial-delay-ms:1000}"
    )
    public void pollAndPublish() {
        try {
            processor.publishNextBatch();
        } catch (RuntimeException ex) {
            log.error("Outbox relay poll cycle failed due to unexpected persistence or runtime error", ex);
        }
    }
}
