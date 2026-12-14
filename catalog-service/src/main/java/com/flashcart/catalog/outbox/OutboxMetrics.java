package com.flashcart.catalog.outbox;

import com.flashcart.catalog.repository.OutboxEventRepository;
import com.flashcart.outbox.OutboxRelayMetrics;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Duration;
import java.time.Instant;

@Component
public class OutboxMetrics {

    private static final Logger log = LoggerFactory.getLogger(OutboxMetrics.class);

    public static final String METRIC_RECORDED = "catalog.outbox.recorded";
    public static final String METRIC_PUBLISHED = "catalog.outbox.published";
    public static final String METRIC_PUBLISH_FAILED = "catalog.outbox.publish.failed";
    public static final String METRIC_PENDING = "catalog.outbox.pending";
    public static final String METRIC_OLDEST_PENDING_AGE = "catalog.outbox.oldest.pending.age.seconds";

    private final MeterRegistry meterRegistry;
    private final OutboxEventRepository outboxEventRepository;

    public OutboxMetrics(MeterRegistry meterRegistry, OutboxEventRepository outboxEventRepository) {
        this.meterRegistry = meterRegistry;
        this.outboxEventRepository = outboxEventRepository;

        Gauge.builder(METRIC_PENDING, this, OutboxMetrics::countPendingEvents)
                .description("Number of unpublished outbox events awaiting Kafka relay")
                .register(meterRegistry);

        Gauge.builder(OutboxRelayMetrics.METRIC_PENDING_EVENTS, this, OutboxMetrics::countPendingEvents)
                .description("Number of unpublished outbox events awaiting Kafka relay")
                .register(meterRegistry);

        Gauge.builder(METRIC_OLDEST_PENDING_AGE, this, OutboxMetrics::oldestPendingAgeSeconds)
                .description("Age in seconds of the oldest unpublished outbox event")
                .register(meterRegistry);
    }

    public void recordEventRecorded(String eventType) {
        runAfterCommitOrNow(() -> meterRegistry.counter(METRIC_RECORDED, "eventType", eventType).increment());
    }

    public void recordEventPublished(String eventType) {
        runAfterCommitOrNow(() -> meterRegistry.counter(METRIC_PUBLISHED, "eventType", eventType).increment());
    }

    public void recordPublishFailure(String eventType) {
        meterRegistry.counter(METRIC_PUBLISH_FAILED, "eventType", eventType).increment();
    }

    private double countPendingEvents() {
        try {
            return outboxEventRepository.countByPublishedAtIsNull();
        } catch (DataAccessException ex) {
            log.warn("Failed to query pending outbox count for metrics", ex);
            return Double.NaN;
        }
    }

    private double oldestPendingAgeSeconds() {
        try {
            return outboxEventRepository.findOldestUnpublishedCreatedAt()
                    .map(oldest -> Math.max(0.0, Duration.between(oldest, Instant.now()).toMillis() / 1000.0))
                    .orElse(0.0);
        } catch (DataAccessException ex) {
            log.warn("Failed to query oldest pending outbox age for metrics", ex);
            return Double.NaN;
        }
    }

    private void runAfterCommitOrNow(Runnable action) {
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    action.run();
                }
            });
        } else {
            action.run();
        }
    }
}
