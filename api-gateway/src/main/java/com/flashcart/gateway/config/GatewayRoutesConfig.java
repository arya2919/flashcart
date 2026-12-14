package com.flashcart.gateway.config;

import com.flashcart.gateway.ratelimit.PerUserConcurrencyFilterFactory;
import com.flashcart.gateway.ratelimit.RateLimitingGatewayFilterFactory;
import org.springframework.cloud.gateway.route.RouteLocator;
import org.springframework.cloud.gateway.route.builder.RouteLocatorBuilder;
import org.springframework.cloud.gateway.support.RouteMetadataUtils;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;

@Configuration
public class GatewayRoutesConfig {

    @Bean
    public RouteLocator flashCartRoutes(
            RouteLocatorBuilder builder,
            GatewayProperties properties,
            RateLimitingGatewayFilterFactory rateLimiter,
            PerUserConcurrencyFilterFactory concurrencyLimiter
    ) {
        GatewayProperties.Services services = properties.services();
        GatewayProperties.RateLimit rl = properties.rateLimit();
        int maxConcurrentOrders = properties.publicDemo().maxConcurrentOrderCreatesPerUser();

        return builder.routes()
                // Catalog reads (20 req/s, burst 40, fail-open)
                .route("catalog-products-read", r -> r
                        .method(HttpMethod.GET)
                        .and()
                        .path("/api/catalog/products", "/api/catalog/products/**")
                        .filters(f -> f
                                .filter(rateLimiter.forRoute("catalog-products-read", rl.read()))
                                .rewritePath("/api/catalog/(?<segment>.*)", "/${segment}"))
                        .uri(services.catalogUrl()))
                .route("catalog-categories-read", r -> r
                        .method(HttpMethod.GET)
                        .and()
                        .path("/api/catalog/categories", "/api/catalog/categories/**")
                        .filters(f -> f
                                .filter(rateLimiter.forRoute("catalog-categories-read", rl.read()))
                                .rewritePath("/api/catalog/(?<segment>.*)", "/${segment}"))
                        .uri(services.catalogUrl()))
                // Catalog writes (5 req/s, burst 10, fail-closed)
                .route("catalog-write", r -> r
                        .method(HttpMethod.POST, HttpMethod.PUT, HttpMethod.PATCH, HttpMethod.DELETE)
                        .and()
                        .path("/api/catalog/products", "/api/catalog/products/**", "/api/catalog/categories", "/api/catalog/categories/**")
                        .filters(f -> f
                                .filter(rateLimiter.forRoute("catalog-write", rl.catalogWrite()))
                                .rewritePath("/api/catalog/(?<segment>.*)", "/${segment}"))
                        .uri(services.catalogUrl()))
                // Search reads (20 req/s, burst 40, fail-open)
                .route("search-read", r -> r
                        .method(HttpMethod.GET)
                        .and()
                        .path("/api/search", "/api/search/**")
                        .filters(f -> f
                                .filter(rateLimiter.forRoute("search-read", rl.read()))
                                .rewritePath("/api/search(?<segment>/?.*)", "/search${segment}"))
                        .uri(services.searchUrl()))
                // Cart reads (20 req/s, burst 40, fail-open)
                .route("cart-read", r -> r
                        .method(HttpMethod.GET)
                        .and()
                        .path("/api/cart", "/api/cart/**")
                        .filters(f -> f
                                .filter(rateLimiter.forRoute("cart-read", rl.read()))
                                .rewritePath("/api/cart(?<segment>/?.*)", "/cart${segment}"))
                        .uri(services.cartUrl()))
                // Cart writes (10 req/s, burst 20, fail-open)
                .route("cart-write", r -> r
                        .method(HttpMethod.POST, HttpMethod.PUT, HttpMethod.DELETE)
                        .and()
                        .path("/api/cart", "/api/cart/**")
                        .filters(f -> f
                                .filter(rateLimiter.forRoute("cart-write", rl.cartWrite()))
                                .rewritePath("/api/cart(?<segment>/?.*)", "/cart${segment}"))
                        .uri(services.cartUrl()))
                // Orders create (2 req/s, burst 5, fail-closed + per-session in-flight concurrency cap)
                .route("orders-create", r -> r
                        .method(HttpMethod.POST)
                        .and()
                        .path("/api/orders")
                        .filters(f -> f
                                .filter(concurrencyLimiter.forRoute("orders-create", maxConcurrentOrders))
                                .filter(rateLimiter.forRoute("orders-create", rl.orderCreate()))
                                .rewritePath("/api/orders(?<segment>/?.*)", "/orders${segment}"))
                        .uri(services.orderUrl()))
                // Orders SSE streaming (response-timeout disabled, no buffering, dedicated SSE rate limit)
                .route("orders-events-sse", r -> r
                        .method(HttpMethod.GET)
                        .and()
                        .path("/api/orders/*/events")
                        .filters(f -> f
                                .filter(rateLimiter.forRoute("orders-events-sse", rl.sseStream()))
                                .rewritePath("/api/orders/(?<id>[^/]+)/events", "/orders/${id}/events")
                                .setResponseHeader("X-Accel-Buffering", "no")
                                .setResponseHeader(HttpHeaders.CACHE_CONTROL, "no-cache, no-transform"))
                        .metadata(RouteMetadataUtils.RESPONSE_TIMEOUT_ATTR, -1)
                        .uri(services.orderUrl()))
                // Orders reads (20 req/s, burst 40, fail-open)
                .route("orders-read", r -> r
                        .method(HttpMethod.GET)
                        .and()
                        .path("/api/orders", "/api/orders/**")
                        .filters(f -> f
                                .filter(rateLimiter.forRoute("orders-read", rl.read()))
                                .rewritePath("/api/orders(?<segment>/?.*)", "/orders${segment}"))
                        .uri(services.orderUrl()))
                .build();
    }
}
