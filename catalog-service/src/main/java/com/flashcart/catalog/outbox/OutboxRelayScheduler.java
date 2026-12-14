package com.flashcart.catalog.outbox;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "flashcart.outbox.relay.enabled", havingValue = "true", matchIfMissing = true)
public class OutboxRelayScheduler {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelayScheduler.class);

    private final OutboxRelayBatchProcessor batchProcessor;

    public OutboxRelayScheduler(OutboxRelayBatchProcessor batchProcessor) {
        this.batchProcessor = batchProcessor;
    }

    @Scheduled(fixedDelayString = "${flashcart.outbox.relay.poll-interval-ms:1000}")
    public void pollAndPublish() {
        try {
            batchProcessor.publishNextBatch();
        } catch (RuntimeException ex) {
            log.error("Outbox relay poll cycle failed due to unexpected persistence or runtime error", ex);
        }
    }
}
