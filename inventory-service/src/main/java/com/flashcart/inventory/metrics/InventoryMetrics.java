package com.flashcart.inventory.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

@Component
public class InventoryMetrics {

    public static final String METRIC_RESERVATIONS = "inventory.reservations";
    public static final String METRIC_RESERVATION_DURATION = "inventory.reservation.duration";
    public static final String METRIC_RESERVATIONS_EXPIRED = "inventory.reservations.expired";

    private final MeterRegistry meterRegistry;
    private final Counter expiredReservationsCounter;

    public InventoryMetrics(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;
        this.expiredReservationsCounter = Counter.builder(METRIC_RESERVATIONS_EXPIRED)
                .description("Total HELD reservations expired and returned to available stock after commit")
                .register(meterRegistry);
    }

    public void recordReservationOutcome(String action, String outcome, long durationNanos) {
        Counter.builder(METRIC_RESERVATIONS)
                .description("Total inventory reservation operations by action and outcome")
                .tag("action", action)
                .tag("outcome", outcome)
                .register(meterRegistry)
                .increment();

        Timer.builder(METRIC_RESERVATION_DURATION)
                .description("Duration of inventory reservation operations")
                .tag("action", action)
                .register(meterRegistry)
                .record(Math.max(0L, durationNanos), TimeUnit.NANOSECONDS);
    }

    public void recordExpiredReservations(int count) {
        if (count > 0) {
            expiredReservationsCounter.increment(count);
        }
    }
}
