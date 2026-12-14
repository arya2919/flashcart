package com.flashcart.gateway.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

@Component
public class GatewayMetrics {

    public static final String METRIC_BLOCKED = "gateway.blocked.requests";
    public static final String METRIC_DOWNSTREAM_ERRORS = "gateway.downstream.errors";
    public static final String METRIC_RATE_LIMITED = "gateway.rate.limited";
    public static final String METRIC_RATE_LIMITER_ERRORS = "gateway.rate.limiter.errors";

    private final MeterRegistry meterRegistry;

    public GatewayMetrics(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;
    }

    public void recordBlocked(String category) {
        Counter.builder(METRIC_BLOCKED)
                .description("Requests blocked at the API gateway edge")
                .tag("category", safe(category))
                .register(meterRegistry)
                .increment();
    }

    public void recordDownstreamError(int statusCode) {
        Counter.builder(METRIC_DOWNSTREAM_ERRORS)
                .description("Downstream 502/503/504 errors translated to ProblemDetail by API gateway")
                .tag("status", String.valueOf(statusCode))
                .register(meterRegistry)
                .increment();
    }

    public void recordRateLimited(String route) {
        Counter.builder(METRIC_RATE_LIMITED)
                .description("Requests rejected with 429 Too Many Requests by Redis token-bucket rate limiter")
                .tag("route", safe(route))
                .register(meterRegistry)
                .increment();
    }

    public void recordRateLimiterError(String route, String action) {
        Counter.builder(METRIC_RATE_LIMITER_ERRORS)
                .description("Redis rate-limiter errors by route and outage action (fail_closed or fail_open)")
                .tag("route", safe(route))
                .tag("action", safe(action))
                .register(meterRegistry)
                .increment();
    }

    private static String safe(String value) {
        return (value == null || value.isBlank()) ? "unknown" : value;
    }
}
