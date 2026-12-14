package com.flashcart.gateway.ratelimit;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.gateway.filter.RequestIdGlobalFilter;
import com.flashcart.gateway.metrics.GatewayMetrics;
import org.springframework.cloud.gateway.filter.GatewayFilter;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.time.Instant;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Non-blocking per-user/session in-flight concurrency limiter for expensive write routes
 * (such as POST /api/orders) to prevent a single visitor from stacking concurrent checkouts.
 */
@Component
public class PerUserConcurrencyFilterFactory {

    private final TrustedRateLimitKeyResolver keyResolver;
    private final GatewayMetrics metrics;
    private final ObjectMapper objectMapper;
    private final ConcurrentHashMap<String, AtomicInteger> inFlight = new ConcurrentHashMap<>();

    public PerUserConcurrencyFilterFactory(
            TrustedRateLimitKeyResolver keyResolver,
            GatewayMetrics metrics,
            ObjectMapper objectMapper
    ) {
        this.keyResolver = keyResolver;
        this.metrics = metrics;
        this.objectMapper = objectMapper;
    }

    public GatewayFilter forRoute(String routeId, int maxConcurrentPerKey) {
        int limit = Math.max(1, maxConcurrentPerKey);
        return (exchange, chain) -> keyResolver.resolve(exchange)
                .flatMap(key -> {
                    String bucketKey = routeId + ":" + key;
                    AtomicInteger counter = inFlight.computeIfAbsent(bucketKey, ignored -> new AtomicInteger(0));
                    int active = counter.incrementAndGet();
                    if (active > limit) {
                        decrementAndCleanup(bucketKey, counter);
                        metrics.recordRateLimited(routeId + "-concurrency");
                        return writeTooManyConcurrent(exchange, routeId, limit);
                    }
                    return chain.filter(exchange)
                            .doFinally(ignored -> decrementAndCleanup(bucketKey, counter));
                });
    }

    private void decrementAndCleanup(String bucketKey, AtomicInteger counter) {
        if (counter.decrementAndGet() <= 0) {
            inFlight.remove(bucketKey, counter);
        }
    }

    private Mono<Void> writeTooManyConcurrent(ServerWebExchange exchange, String routeId, int limit) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(
                HttpStatus.TOO_MANY_REQUESTS,
                "Too many concurrent requests for route " + routeId + " (max " + limit + " in-flight)"
        );
        problem.setType(URI.create("https://flashcart.dev/problems/concurrent_request_limit"));
        problem.setTitle(HttpStatus.TOO_MANY_REQUESTS.getReasonPhrase());
        problem.setInstance(URI.create(exchange.getRequest().getURI().getRawPath()));
        problem.setProperty("errorCode", "CONCURRENT_REQUEST_LIMIT");
        problem.setProperty("route", routeId);
        problem.setProperty("retryAfterSeconds", 1);
        problem.setProperty("requestId", exchange.getAttribute(RequestIdGlobalFilter.ATTR_REQUEST_ID));
        problem.setProperty("timestamp", Instant.now().toString());

        exchange.getResponse().setStatusCode(HttpStatus.TOO_MANY_REQUESTS);
        exchange.getResponse().getHeaders().setContentType(MediaType.APPLICATION_PROBLEM_JSON);
        exchange.getResponse().getHeaders().set(HttpHeaders.RETRY_AFTER, "1");
        try {
            byte[] bytes = objectMapper.writeValueAsBytes(problem);
            DataBuffer buffer = exchange.getResponse().bufferFactory().wrap(bytes);
            return exchange.getResponse().writeWith(Mono.just(buffer));
        } catch (Exception ex) {
            return exchange.getResponse().setComplete();
        }
    }
}
