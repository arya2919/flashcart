package com.flashcart.order.client;

import com.flashcart.order.api.error.OrderException;
import com.flashcart.order.config.OrderProperties;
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
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

@Component
public class CatalogClient {

    private final RestClient restClient;
    private final CircuitBreaker circuitBreaker;
    private final Retry retry;
    private final Bulkhead bulkhead;
    private final long overallDeadlineNanos;

    public CatalogClient(
            RestClient.Builder restClientBuilder,
            OrderProperties properties,
            CircuitBreaker orderCatalogCircuitBreaker,
            Retry orderCatalogRetry,
            Bulkhead orderCatalogBulkhead
    ) {
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(Duration.ofMillis(properties.catalog().connectTimeoutMs()));
        factory.setReadTimeout(Duration.ofMillis(properties.catalog().readTimeoutMs()));
        this.restClient = restClientBuilder
                .baseUrl(properties.catalog().baseUrl())
                .requestFactory(factory)
                .build();
        this.circuitBreaker = orderCatalogCircuitBreaker;
        this.retry = orderCatalogRetry;
        this.bulkhead = orderCatalogBulkhead;
        this.overallDeadlineNanos = TimeUnit.MILLISECONDS.toNanos(properties.resilience().overallDeadlineMs());
    }

    public CatalogProductDto fetchProduct(UUID productId) {
        long deadlineNanos = System.nanoTime() + overallDeadlineNanos;

        Supplier<CatalogProductDto> call = () -> {
            if (System.nanoTime() > deadlineNanos) {
                throw new OrderException(
                        HttpStatus.SERVICE_UNAVAILABLE,
                        "CATALOG_UNAVAILABLE",
                        "Catalog request overall deadline exceeded for productId=" + productId,
                        Map.of("productId", productId.toString())
                );
            }
            return executeHttpGet(productId);
        };

        // Decorator order: Retry (outer) -> CircuitBreaker -> Bulkhead -> HTTP call (inner).
        // Never uses stale fallback: authoritative checkout must fail fast with 503 when catalog is unavailable.
        Supplier<CatalogProductDto> decorated = Retry.decorateSupplier(
                retry,
                CircuitBreaker.decorateSupplier(
                        circuitBreaker,
                        Bulkhead.decorateSupplier(bulkhead, call)
                )
        );

        try {
            return decorated.get();
        } catch (OrderException ex) {
            throw ex;
        } catch (CallNotPermittedException ex) {
            throw new OrderException(
                    HttpStatus.SERVICE_UNAVAILABLE,
                    "CATALOG_UNAVAILABLE",
                    "Catalog circuit breaker is OPEN while validating product: " + productId,
                    Map.of("productId", productId.toString())
            );
        } catch (BulkheadFullException ex) {
            throw new OrderException(
                    HttpStatus.SERVICE_UNAVAILABLE,
                    "CATALOG_UNAVAILABLE",
                    "Catalog bulkhead is saturated while validating product: " + productId,
                    Map.of("productId", productId.toString())
            );
        } catch (RestClientException ex) {
            throw new OrderException(
                    HttpStatus.SERVICE_UNAVAILABLE,
                    "CATALOG_UNAVAILABLE",
                    "Catalog service is unavailable while validating product: " + productId,
                    Map.of("productId", productId.toString())
            );
        }
    }

    private CatalogProductDto executeHttpGet(UUID productId) {
        try {
            CatalogProductDto product = restClient.get()
                    .uri("/products/{id}", productId)
                    .retrieve()
                    .body(CatalogProductDto.class);
            if (product == null || product.id() == null || product.sku() == null || product.name() == null
                    || product.currency() == null) {
                throw new OrderException(
                        HttpStatus.SERVICE_UNAVAILABLE,
                        "CATALOG_UNAVAILABLE",
                        "Catalog service returned an incomplete product payload for productId=" + productId,
                        Map.of("productId", productId.toString())
                );
            }
            return product;
        } catch (HttpClientErrorException.NotFound ex) {
            // Business 404: never retried and never recorded as a circuit-breaker failure
            throw new OrderException(
                    HttpStatus.UNPROCESSABLE_ENTITY,
                    "PRODUCT_NOT_FOUND",
                    "Product not found in catalog: " + productId,
                    Map.of("productId", productId.toString())
            );
        }
    }
}
