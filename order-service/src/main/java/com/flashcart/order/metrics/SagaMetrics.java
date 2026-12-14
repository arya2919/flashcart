package com.flashcart.order.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

@Component
public class SagaMetrics {

    public static final String METRIC_STARTED = "saga.started";
    public static final String METRIC_COMPLETED = "saga.completed";
    public static final String METRIC_RETRIES = "saga.step.retries";
    public static final String METRIC_COMPENSATIONS = "saga.compensations";
    public static final String METRIC_MANUAL_INTERVENTION = "saga.manual.intervention";

    private final MeterRegistry meterRegistry;
    private final Counter startedCounter;

    public SagaMetrics(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;
        this.startedCounter = Counter.builder(METRIC_STARTED)
                .description("Total checkout sagas initiated")
                .register(meterRegistry);
    }

    public void recordStarted() {
        startedCounter.increment();
    }

    public void recordCompleted(String outcome) {
        Counter.builder(METRIC_COMPLETED)
                .description("Total checkout sagas reaching terminal state")
                .tag("outcome", outcome)
                .register(meterRegistry)
                .increment();
    }

    public void recordRetry(String step) {
        Counter.builder(METRIC_RETRIES)
                .description("Total checkout saga step retry attempts")
                .tag("step", step)
                .register(meterRegistry)
                .increment();
    }

    public void recordCompensation(String step, String outcome) {
        Counter.builder(METRIC_COMPENSATIONS)
                .description("Total checkout saga compensation steps by outcome")
                .tag("step", step)
                .tag("outcome", outcome)
                .register(meterRegistry)
                .increment();
    }

    public void recordManualIntervention(String step) {
        Counter.builder(METRIC_MANUAL_INTERVENTION)
                .description("Total checkout sagas escalated to MANUAL_INTERVENTION")
                .tag("step", step)
                .register(meterRegistry)
                .increment();
    }
}
