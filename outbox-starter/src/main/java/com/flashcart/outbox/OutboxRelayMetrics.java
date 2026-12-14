package com.flashcart.outbox;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Duration;
import java.time.Instant;

public class OutboxRelayMetrics {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelayMetrics.class);

    public static final String METRIC_PENDING_EVENTS = "outbox.pending.events";
    public static final String METRIC_OLDEST_PENDING_AGE = "outbox.oldest.pending.age.seconds";

    private final MeterRegistry meterRegistry;
    private final OutboxStore outboxStore;
    private final String publishedMetricName;
    private final String publishFailedMetricName;

    public OutboxRelayMetrics(MeterRegistry meterRegistry, OutboxStore outboxStore, String metricPrefix) {
        this.meterRegistry = meterRegistry;
        this.outboxStore = outboxStore;
        String prefix = (metricPrefix != null && !metricPrefix.isBlank()) ? metricPrefix.trim() : "outbox.relay";
        this.publishedMetricName = prefix + ".published";
        this.publishFailedMetricName = prefix + ".publish.failed";

        Gauge.builder(METRIC_PENDING_EVENTS, this, OutboxRelayMetrics::countPendingEvents)
                .description("Number of unpublished outbox events awaiting Kafka relay")
                .register(meterRegistry);

        Gauge.builder(METRIC_OLDEST_PENDING_AGE, this, OutboxRelayMetrics::oldestPendingAgeSeconds)
                .description("Age in seconds of the oldest unpublished outbox event")
                .register(meterRegistry);
    }

    public void recordEventPublished(String eventType) {
        runAfterCommitOrNow(() -> meterRegistry.counter(publishedMetricName, "eventType", eventType).increment());
    }

    public void recordPublishFailure(String eventType) {
        meterRegistry.counter(publishFailedMetricName, "eventType", eventType).increment();
    }

    public String publishedMetricName() {
        return publishedMetricName;
    }

    public String publishFailedMetricName() {
        return publishFailedMetricName;
    }

    private double countPendingEvents() {
        try {
            return outboxStore.countPending();
        } catch (DataAccessException ex) {
            log.warn("Failed to query pending outbox count for metrics", ex);
            return Double.NaN;
        }
    }

    private double oldestPendingAgeSeconds() {
        try {
            return outboxStore.findOldestPendingCreatedAt()
                    .map(oldest -> Math.max(0.0, Duration.between(oldest, Instant.now()).toMillis() / 1000.0))
                    .orElse(0.0);
        } catch (DataAccessException ex) {
            log.warn("Failed to query oldest pending outbox age for metrics", ex);
            return Double.NaN;
        }
    }

    private static void runAfterCommitOrNow(Runnable action) {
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
