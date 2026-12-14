package com.flashcart.order.client;

import com.flashcart.order.config.OrderProperties;
import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadConfig;
import io.github.resilience4j.bulkhead.BulkheadFullException;
import io.github.resilience4j.bulkhead.BulkheadRegistry;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.core.IntervalFunction;
import io.github.resilience4j.micrometer.tagged.TaggedBulkheadMetrics;
import io.github.resilience4j.micrometer.tagged.TaggedCircuitBreakerMetrics;
import io.github.resilience4j.micrometer.tagged.TaggedRetryMetrics;
import io.github.resilience4j.retry.Retry;
import io.github.resilience4j.retry.RetryConfig;
import io.github.resilience4j.retry.RetryRegistry;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.ResourceAccessException;

import java.time.Duration;

@Configuration
public class CatalogResilienceConfig {

    public static final String CATALOG_CLIENT_NAME = "catalogClient";

    @Bean
    public CircuitBreakerRegistry orderCatalogCircuitBreakerRegistry(
            OrderProperties properties,
            MeterRegistry meterRegistry
    ) {
        OrderProperties.Resilience cfg = properties.resilience();
        CircuitBreakerConfig cbConfig = CircuitBreakerConfig.custom()
                .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
                .slidingWindowSize(cfg.cbSlidingWindowSize())
                .minimumNumberOfCalls(cfg.cbMinimumNumberOfCalls())
                .failureRateThreshold(cfg.cbFailureRateThreshold())
                .waitDurationInOpenState(Duration.ofMillis(cfg.cbOpenDurationMs()))
                .permittedNumberOfCallsInHalfOpenState(cfg.cbHalfOpenCalls())
                .automaticTransitionFromOpenToHalfOpenEnabled(true)
                .recordException(CatalogResilienceConfig::isTransientFailure)
                .build();
        CircuitBreakerRegistry registry = CircuitBreakerRegistry.of(cbConfig);
        TaggedCircuitBreakerMetrics.ofCircuitBreakerRegistry(registry).bindTo(meterRegistry);
        return registry;
    }

    @Bean
    public CircuitBreaker orderCatalogCircuitBreaker(CircuitBreakerRegistry registry) {
        return registry.circuitBreaker(CATALOG_CLIENT_NAME);
    }

    @Bean
    public RetryRegistry orderCatalogRetryRegistry(OrderProperties properties, MeterRegistry meterRegistry) {
        OrderProperties.Resilience cfg = properties.resilience();
        RetryConfig retryConfig = RetryConfig.custom()
                .maxAttempts(cfg.retryMaxAttempts())
                .intervalFunction(IntervalFunction.ofExponentialRandomBackoff(
                        Duration.ofMillis(cfg.retryInitialWaitMs()), 2.0, 0.5))
                .retryOnException(CatalogResilienceConfig::isTransientFailure)
                .ignoreExceptions(CallNotPermittedException.class, BulkheadFullException.class)
                .build();
        RetryRegistry registry = RetryRegistry.of(retryConfig);
        TaggedRetryMetrics.ofRetryRegistry(registry).bindTo(meterRegistry);
        return registry;
    }

    @Bean
    public Retry orderCatalogRetry(RetryRegistry registry) {
        return registry.retry(CATALOG_CLIENT_NAME);
    }

    @Bean
    public BulkheadRegistry orderCatalogBulkheadRegistry(OrderProperties properties, MeterRegistry meterRegistry) {
        OrderProperties.Resilience cfg = properties.resilience();
        BulkheadConfig bulkheadConfig = BulkheadConfig.custom()
                .maxConcurrentCalls(cfg.bulkheadMaxConcurrentCalls())
                .maxWaitDuration(Duration.ZERO)
                .build();
        BulkheadRegistry registry = BulkheadRegistry.of(bulkheadConfig);
        TaggedBulkheadMetrics.ofBulkheadRegistry(registry).bindTo(meterRegistry);
        return registry;
    }

    @Bean
    public Bulkhead orderCatalogBulkhead(BulkheadRegistry registry) {
        return registry.bulkhead(CATALOG_CLIENT_NAME);
    }

    static boolean isTransientFailure(Throwable ex) {
        if (ex instanceof CallNotPermittedException || ex instanceof BulkheadFullException) {
            return false;
        }
        if (ex instanceof ResourceAccessException || ex instanceof HttpServerErrorException) {
            return true;
        }
        if (ex instanceof HttpClientErrorException clientEx) {
            return clientEx.getStatusCode().value() == 429;
        }
        return false;
    }
}
