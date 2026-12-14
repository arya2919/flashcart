package com.flashcart.cart.catalog;

import com.flashcart.cart.api.error.CartException;
import com.flashcart.cart.config.CartProperties;
import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadFullException;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.retry.Retry;
import org.springframework.http.HttpStatus;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

@Component
public class RestCatalogClient implements CatalogClient {

    private final RestClient restClient;
    private final CircuitBreaker circuitBreaker;
    private final Retry retry;
    private final Bulkhead bulkhead;
    private final long overallDeadlineNanos;

    public RestCatalogClient(
            RestClient.Builder restClientBuilder,
            CartProperties properties,
            CircuitBreaker catalogCircuitBreaker,
            Retry catalogRetry,
            Bulkhead catalogBulkhead
    ) {
        SimpleClientHttpRequestFactory requestFactory = new SimpleClientHttpRequestFactory();
        requestFactory.setConnectTimeout(Duration.ofMillis(properties.catalog().connectTimeoutMs()));
        requestFactory.setReadTimeout(Duration.ofMillis(properties.catalog().readTimeoutMs()));
        this.restClient = restClientBuilder
                .baseUrl(properties.catalog().baseUrl())
                .requestFactory(requestFactory)
                .build();
        this.circuitBreaker = catalogCircuitBreaker;
        this.retry = catalogRetry;
        this.bulkhead = catalogBulkhead;
        this.overallDeadlineNanos = TimeUnit.MILLISECONDS.toNanos(properties.resilience().overallDeadlineMs());
    }

    @Override
    public Optional<CatalogProductSnapshot> fetchActiveProduct(UUID productId) {
        long deadlineNanos = System.nanoTime() + overallDeadlineNanos;

        Supplier<Optional<CatalogProductSnapshot>> call = () -> {
            if (System.nanoTime() > deadlineNanos) {
                throw new CartException(
                        HttpStatus.SERVICE_UNAVAILABLE,
                        "CATALOG_UNAVAILABLE",
                        "Catalog request overall deadline exceeded"
                );
            }
            return executeHttpGet(productId);
        };

        // Decorator order: Retry (outer) -> CircuitBreaker -> Bulkhead -> HTTP call (inner).
        // Retry ignores CallNotPermittedException & BulkheadFullException so open breakers/full bulkheads fail fast.
        Supplier<Optional<CatalogProductSnapshot>> decorated = Retry.decorateSupplier(
                retry,
                CircuitBreaker.decorateSupplier(
                        circuitBreaker,
                        Bulkhead.decorateSupplier(bulkhead, call)
                )
        );

        try {
            return decorated.get();
        } catch (CartException ex) {
            throw ex;
        } catch (CallNotPermittedException ex) {
            throw new CartException(
                    HttpStatus.SERVICE_UNAVAILABLE,
                    "CATALOG_UNAVAILABLE",
                    "Catalog circuit breaker is OPEN",
                    ex
            );
        } catch (BulkheadFullException ex) {
            throw new CartException(
                    HttpStatus.SERVICE_UNAVAILABLE,
                    "CATALOG_UNAVAILABLE",
                    "Catalog bulkhead is saturated",
                    ex
            );
        } catch (RestClientException ex) {
            throw new CartException(
                    HttpStatus.SERVICE_UNAVAILABLE,
                    "CATALOG_UNAVAILABLE",
                    "Catalog service is currently unavailable",
                    ex
            );
        }
    }

    private Optional<CatalogProductSnapshot> executeHttpGet(UUID productId) {
        try {
            CatalogProductSnapshot snapshot = restClient.get()
                    .uri("/products/{id}", productId)
                    .retrieve()
                    .body(CatalogProductSnapshot.class);
            if (snapshot == null || !snapshot.isActive()) {
                return Optional.empty();
            }
            return Optional.of(snapshot);
        } catch (HttpClientErrorException.NotFound ex) {
            // Business 404: never retried and never recorded as a circuit-breaker failure
            return Optional.empty();
        }
    }
}
