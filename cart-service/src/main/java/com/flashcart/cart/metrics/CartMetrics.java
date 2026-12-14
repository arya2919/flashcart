package com.flashcart.cart.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class CartMetrics {

    public static final String METRIC_CATALOG_CACHE_REQUESTS = "cart.catalog_cache.requests";
    public static final String METRIC_CATALOG_CACHE_HIT_RATIO = "cart.catalog_cache.hit_ratio";
    public static final String METRIC_OPERATIONS_DURATION = "cart.operations.duration";

    private final MeterRegistry meterRegistry;
    private final AtomicLong hits = new AtomicLong(0L);
    private final AtomicLong misses = new AtomicLong(0L);

    public CartMetrics(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;
        Gauge.builder(METRIC_CATALOG_CACHE_HIT_RATIO, this, CartMetrics::computeHitRatio)
                .description("Cumulative cache hit ratio for catalog product snapshots in cart-service")
                .register(meterRegistry);
    }

    public void recordCacheOutcome(String outcome) {
        if ("hit".equals(outcome) || "negative_hit".equals(outcome)) {
            hits.incrementAndGet();
        } else if ("miss".equals(outcome) || "not_found".equals(outcome)) {
            misses.incrementAndGet();
        }
        Counter.builder(METRIC_CATALOG_CACHE_REQUESTS)
                .description("Total catalog product cache lookups in cart-service (mutually exclusive outcomes)")
                .tag("outcome", outcome)
                .register(meterRegistry)
                .increment();
    }

    public void recordOperation(String operation, long durationNanos) {
        Timer.builder(METRIC_OPERATIONS_DURATION)
                .description("Duration of cart operations")
                .tag("operation", operation)
                .register(meterRegistry)
                .record(Math.max(0L, durationNanos), TimeUnit.NANOSECONDS);
    }

    public double computeHitRatio() {
        long h = hits.get();
        long total = h + misses.get();
        return total == 0L ? 0.0 : ((double) h) / total;
    }
}
