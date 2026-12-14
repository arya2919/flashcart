package com.flashcart.order.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;

@ConfigurationProperties(prefix = "flashcart.order")
public record OrderProperties(
        long idempotencyTtlHours,
        Catalog catalog,
        Saga saga,
        Resilience resilience
) {
    public OrderProperties {
        idempotencyTtlHours = idempotencyTtlHours > 0 ? idempotencyTtlHours : 24L;
        catalog = catalog != null ? catalog : new Catalog("http://127.0.0.1:8081", 500, 2000);
        saga = saga != null ? saga : new Saga(true, true, 10_000L, 10_000L, 50, 30L, 3);
        resilience = resilience != null ? resilience : Resilience.defaults();
    }

    public static OrderProperties defaults() {
        return new OrderProperties(
                24L,
                new Catalog("http://127.0.0.1:8081", 500, 2000),
                new Saga(true, true, 10_000L, 10_000L, 50, 30L, 3),
                Resilience.defaults()
        );
    }

    public record Catalog(
            String baseUrl,
            int connectTimeoutMs,
            int readTimeoutMs
    ) {
        public Catalog {
            baseUrl = (baseUrl != null && !baseUrl.isBlank()) ? baseUrl : "http://127.0.0.1:8081";
            connectTimeoutMs = connectTimeoutMs > 0 ? connectTimeoutMs : 500;
            readTimeoutMs = readTimeoutMs > 0 ? readTimeoutMs : 2000;
        }
    }

    public record Saga(
            boolean enabled,
            boolean watchdogEnabled,
            long pollIntervalMs,
            long initialDelayMs,
            int batchSize,
            long stepTimeoutSeconds,
            int maxRetries
    ) {
        public Saga {
            pollIntervalMs = pollIntervalMs > 0 ? pollIntervalMs : 10_000L;
            initialDelayMs = initialDelayMs >= 0 ? initialDelayMs : 10_000L;
            batchSize = batchSize > 0 ? Math.min(batchSize, 500) : 50;
            stepTimeoutSeconds = stepTimeoutSeconds > 0 ? stepTimeoutSeconds : 30L;
            maxRetries = maxRetries >= 0 ? maxRetries : 3;
        }
    }

    public record Resilience(
            long overallDeadlineMs,
            int retryMaxAttempts,
            long retryInitialWaitMs,
            int cbSlidingWindowSize,
            int cbMinimumNumberOfCalls,
            float cbFailureRateThreshold,
            long cbOpenDurationMs,
            int cbHalfOpenCalls,
            int bulkheadMaxConcurrentCalls
    ) {
        public Resilience {
            overallDeadlineMs = overallDeadlineMs > 0 ? overallDeadlineMs : 5000L;
            retryMaxAttempts = retryMaxAttempts > 0 ? retryMaxAttempts : 3;
            retryInitialWaitMs = retryInitialWaitMs > 0 ? retryInitialWaitMs : 100L;
            cbSlidingWindowSize = cbSlidingWindowSize > 0 ? cbSlidingWindowSize : 20;
            cbMinimumNumberOfCalls = cbMinimumNumberOfCalls > 0 ? cbMinimumNumberOfCalls : 20;
            cbFailureRateThreshold = cbFailureRateThreshold > 0.0f ? cbFailureRateThreshold : 50.0f;
            cbOpenDurationMs = cbOpenDurationMs > 0 ? cbOpenDurationMs : 10000L;
            cbHalfOpenCalls = cbHalfOpenCalls > 0 ? cbHalfOpenCalls : 3;
            bulkheadMaxConcurrentCalls = bulkheadMaxConcurrentCalls > 0 ? bulkheadMaxConcurrentCalls : 25;
        }

        public static Resilience defaults() {
            return new Resilience(5000L, 3, 100L, 20, 20, 50.0f, 10000L, 3, 25);
        }
    }

    @Configuration
    @EnableConfigurationProperties(OrderProperties.class)
    static class OrderPropertiesConfig {
    }
}
