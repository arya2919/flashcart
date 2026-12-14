package com.flashcart.search.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.TimeUnit;

@Component
public class SearchIndexerMetrics {

    public static final String METRIC_EVENTS_PROCESSED = "search.indexer.events.processed";
    public static final String METRIC_ES_DURATION = "search.indexer.es.duration";
    public static final String METRIC_EVENT_LAG = "search.indexer.event.lag";
    public static final String METRIC_INFRASTRUCTURE_PAUSES = "search.indexer.infrastructure.pauses";

    private final MeterRegistry meterRegistry;
    private final Timer esDurationTimer;
    private final Timer eventLagTimer;
    private final Counter infrastructurePauseCounter;

    public SearchIndexerMetrics(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;
        this.esDurationTimer = Timer.builder(METRIC_ES_DURATION)
                .description("Duration of synchronous Elasticsearch index requests")
                .register(meterRegistry);
        this.eventLagTimer = Timer.builder(METRIC_EVENT_LAG)
                .description("End-to-end lag from catalog event occurredAt to search indexer completion")
                .register(meterRegistry);
        this.infrastructurePauseCounter = Counter.builder(METRIC_INFRASTRUCTURE_PAUSES)
                .description("Number of times the Kafka consumer paused due to prolonged Elasticsearch outage")
                .register(meterRegistry);
    }

    public void recordEventProcessed(String eventType, String outcome) {
        String safeEventType = (eventType == null || eventType.isBlank()) ? "UNKNOWN" : eventType;
        Counter.builder(METRIC_EVENTS_PROCESSED)
                .description("Total catalog product events processed by search-service")
                .tag("eventType", safeEventType)
                .tag("outcome", outcome)
                .register(meterRegistry)
                .increment();
    }

    public void recordEsDuration(long durationNanos) {
        esDurationTimer.record(Math.max(0L, durationNanos), TimeUnit.NANOSECONDS);
    }

    public void recordEventLag(Instant occurredAt) {
        if (occurredAt == null) {
            return;
        }
        Duration lag = Duration.between(occurredAt, Instant.now());
        if (lag.isNegative()) {
            lag = Duration.ZERO;
        }
        eventLagTimer.record(lag);
    }

    public void recordInfrastructurePause() {
        infrastructurePauseCounter.increment();
    }
}
