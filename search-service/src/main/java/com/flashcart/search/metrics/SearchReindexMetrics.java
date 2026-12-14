package com.flashcart.search.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

@Component
public class SearchReindexMetrics {

    public static final String METRIC_REINDEX_JOBS = "search.reindex.jobs";
    public static final String METRIC_REINDEX_DURATION = "search.reindex.duration";
    public static final String METRIC_REINDEX_DOCUMENTS = "search.reindex.documents";

    private final MeterRegistry meterRegistry;

    public SearchReindexMetrics(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;
    }

    public void recordJobOutcome(String outcome, long durationNanos) {
        Counter.builder(METRIC_REINDEX_JOBS)
                .description("Total admin reindex jobs by outcome")
                .tag("outcome", outcome)
                .register(meterRegistry)
                .increment();

        if (durationNanos >= 0L) {
            Timer.builder(METRIC_REINDEX_DURATION)
                    .description("End-to-end duration of admin reindex jobs")
                    .tag("outcome", outcome)
                    .register(meterRegistry)
                    .record(durationNanos, TimeUnit.NANOSECONDS);
        }
    }

    public void recordDocuments(String outcome, long count) {
        if (count <= 0L) {
            return;
        }
        Counter.builder(METRIC_REINDEX_DOCUMENTS)
                .description("Total documents processed during admin reindex backfill")
                .tag("outcome", outcome)
                .register(meterRegistry)
                .increment(count);
    }
}
