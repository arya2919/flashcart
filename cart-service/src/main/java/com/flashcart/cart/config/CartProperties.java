package com.flashcart.cart.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "flashcart.cart")
public record CartProperties(
        long ttlSeconds,
        long idempotencyTtlSeconds,
        int maxDistinctItems,
        int maxQuantityPerItem,
        long productCacheTtlSeconds,
        long productCacheNegativeTtlSeconds,
        long productCacheJitterSeconds,
        Catalog catalog,
        Resilience resilience
) {
    public CartProperties {
        ttlSeconds = ttlSeconds > 0 ? ttlSeconds : 604800L;
        idempotencyTtlSeconds = idempotencyTtlSeconds > 0 ? idempotencyTtlSeconds : 86400L;
        maxDistinctItems = maxDistinctItems > 0 ? maxDistinctItems : 50;
        maxQuantityPerItem = maxQuantityPerItem > 0 ? maxQuantityPerItem : 99;
        productCacheTtlSeconds = productCacheTtlSeconds > 0 ? productCacheTtlSeconds : 60L;
        productCacheNegativeTtlSeconds = productCacheNegativeTtlSeconds > 0 ? productCacheNegativeTtlSeconds : 10L;
        productCacheJitterSeconds = Math.max(0L, productCacheJitterSeconds);
        catalog = catalog != null ? catalog : new Catalog(null, 500, 2000);
        resilience = resilience != null ? resilience : Resilience.defaults();
    }

    public record Catalog(
            String baseUrl,
            int connectTimeoutMs,
            int readTimeoutMs
    ) {
        public Catalog {
            baseUrl = (baseUrl == null || baseUrl.isBlank()) ? "http://127.0.0.1:8081" : baseUrl.trim();
            connectTimeoutMs = connectTimeoutMs > 0 ? connectTimeoutMs : 500;
            readTimeoutMs = readTimeoutMs > 0 ? readTimeoutMs : 2000;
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
            int bulkheadMaxConcurrentCalls,
            long lkgTtlSeconds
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
            lkgTtlSeconds = lkgTtlSeconds > 0 ? lkgTtlSeconds : 900L;
        }

        public static Resilience defaults() {
            return new Resilience(5000L, 3, 100L, 20, 20, 50.0f, 10000L, 3, 25, 900L);
        }
    }
}
