package com.flashcart.order.dlt;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

@Component
public class DltReplayMetrics {

    public static final String METRIC_JOBS = "order.dlt.replay.jobs";
    public static final String METRIC_RECORDS = "order.dlt.replay.records";
    public static final String METRIC_DURATION = "order.dlt.replay.duration";

    private final MeterRegistry meterRegistry;

    public DltReplayMetrics(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;
    }

    public void recordJob(String dltTopic, boolean dryRun, String outcome, long durationNanos) {
        Counter.builder(METRIC_JOBS)
                .description("Total DLT replay jobs executed or previewed")
                .tag("dltTopic", safeTag(dltTopic))
                .tag("dryRun", String.valueOf(dryRun))
                .tag("outcome", safeTag(outcome))
                .register(meterRegistry)
                .increment();
        if (durationNanos >= 0L) {
            Timer.builder(METRIC_DURATION)
                    .description("Duration of DLT replay jobs")
                    .tag("dltTopic", safeTag(dltTopic))
                    .register(meterRegistry)
                    .record(durationNanos, TimeUnit.NANOSECONDS);
        }
    }

    public void recordItem(String dltTopic, String outcome) {
        Counter.builder(METRIC_RECORDS)
                .description("Total DLT records processed during replay or dry-run")
                .tag("dltTopic", safeTag(dltTopic))
                .tag("outcome", safeTag(outcome))
                .register(meterRegistry)
                .increment();
    }

    private static String safeTag(String value) {
        return (value == null || value.isBlank()) ? "unknown" : value;
    }
}
