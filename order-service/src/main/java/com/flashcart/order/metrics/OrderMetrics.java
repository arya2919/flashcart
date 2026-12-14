package com.flashcart.order.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

@Component
public class OrderMetrics {

    public static final String METRIC_OPERATIONS = "order.operations";
    public static final String METRIC_OPERATION_DURATION = "order.operation.duration";
    public static final String METRIC_SSE_ACTIVE_CONNECTIONS = "order.sse.active.connections";
    public static final String METRIC_SSE_CONNECTIONS = "order.sse.connections";
    public static final String METRIC_SSE_EVENTS_SENT = "order.sse.events.sent";

    private final MeterRegistry meterRegistry;

    public OrderMetrics(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;
    }

    public void recordOperation(String action, String outcome, long durationNanos) {
        Counter.builder(METRIC_OPERATIONS)
                .description("Total order service operations by action and outcome")
                .tag("action", action)
                .tag("outcome", outcome)
                .register(meterRegistry)
                .increment();

        Timer.builder(METRIC_OPERATION_DURATION)
                .description("Duration of order service operations")
                .tag("action", action)
                .register(meterRegistry)
                .record(Math.max(0L, durationNanos), TimeUnit.NANOSECONDS);
    }

    public void registerActiveSseConnectionsGauge(Supplier<Number> activeCountSupplier) {
        Gauge.builder(METRIC_SSE_ACTIVE_CONNECTIONS, activeCountSupplier)
                .description("Current active order status SSE connections on this instance")
                .register(meterRegistry);
    }

    public void recordSseConnection(String outcome) {
        Counter.builder(METRIC_SSE_CONNECTIONS)
                .description("Order SSE connection lifecycle events by outcome")
                .tag("outcome", outcome)
                .register(meterRegistry)
                .increment();
    }

    public void recordSseEventSent(String kind) {
        Counter.builder(METRIC_SSE_EVENTS_SENT)
                .description("Order SSE frames sent by kind (replay, live, heartbeat)")
                .tag("kind", kind)
                .register(meterRegistry)
                .increment();
    }
}
