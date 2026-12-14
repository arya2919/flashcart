package com.flashcart.gateway.ratelimit;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.gateway.config.GatewayProperties;
import com.flashcart.gateway.config.GatewayProperties.TierPolicy;
import com.flashcart.gateway.filter.RequestIdGlobalFilter;
import com.flashcart.gateway.metrics.GatewayMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.cloud.gateway.filter.GatewayFilter;
import org.springframework.cloud.gateway.filter.ratelimit.RedisRateLimiter;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Locale;

/**
 * Non-blocking gateway filter factory executing Spring Cloud Gateway's atomic Redis token-bucket
 * Lua script directly via {@link ReactiveStringRedisTemplate} so Redis errors are never silently
 * swallowed as fail-open, and downstream HTTP errors are never misclassified as Redis failures.
 */
@Component
public class RateLimitingGatewayFilterFactory {

    private static final Logger log = LoggerFactory.getLogger(RateLimitingGatewayFilterFactory.class);

    private final ReactiveStringRedisTemplate redisTemplate;
    private final RedisScript<List<Long>> rateLimiterScript;
    private final TrustedRateLimitKeyResolver keyResolver;
    private final GatewayProperties properties;
    private final GatewayMetrics metrics;
    private final ObjectMapper objectMapper;

    public RateLimitingGatewayFilterFactory(
            ReactiveStringRedisTemplate redisTemplate,
            @Qualifier(RedisRateLimiter.REDIS_SCRIPT_NAME) RedisScript<List<Long>> rateLimiterScript,
            TrustedRateLimitKeyResolver keyResolver,
            GatewayProperties properties,
            GatewayMetrics metrics,
            ObjectMapper objectMapper
    ) {
        this.redisTemplate = redisTemplate;
        this.rateLimiterScript = rateLimiterScript;
        this.keyResolver = keyResolver;
        this.properties = properties;
        this.metrics = metrics;
        this.objectMapper = objectMapper;
    }

    public GatewayFilter forRoute(String routeId, TierPolicy policy) {
        int replenishRate = policy.replenishRate();
        int burstCapacity = policy.burstCapacity();
        int retryAfterSeconds = Math.max(1, (int) Math.ceil(1.0 / replenishRate));
        boolean failClosed = Boolean.TRUE.equals(policy.failClosed());

        return (exchange, chain) -> {
            if (!Boolean.TRUE.equals(properties.rateLimit().enabled())) {
                return chain.filter(exchange);
            }

            Duration redisTimeout = Duration.ofMillis(properties.rateLimit().redisTimeoutMs());
            return keyResolver.resolve(exchange)
                    .flatMap(key -> evaluateTokenBucket(routeId, key, replenishRate, burstCapacity)
                            .timeout(redisTimeout)
                            .onErrorResume(ex -> {
                                String action = failClosed ? "fail_closed" : "fail_open";
                                metrics.recordRateLimiterError(routeId, action);
                                String requestId = exchange.getAttribute(RequestIdGlobalFilter.ATTR_REQUEST_ID);
                                log.warn(
                                        "[requestId={}] Redis rate-limiter error on route={} action={} cause={}",
                                        requestId, routeId, action, ex.getMessage()
                                );
                                return Mono.just(BucketDecision.redisError(failClosed));
                            }))
                    .flatMap(decision -> {
                        if (decision.redisError()) {
                            if (decision.failClosed()) {
                                return writeProblem(
                                        exchange,
                                        HttpStatus.SERVICE_UNAVAILABLE,
                                        "RATE_LIMITER_UNAVAILABLE",
                                        "Rate limiter is unavailable; route " + routeId + " is fail-closed",
                                        routeId,
                                        null
                                );
                            }
                            return chain.filter(exchange);
                        }

                        var headers = exchange.getResponse().getHeaders();
                        headers.set(RedisRateLimiter.REMAINING_HEADER, String.valueOf(decision.tokensLeft()));
                        headers.set(RedisRateLimiter.REPLENISH_RATE_HEADER, String.valueOf(replenishRate));
                        headers.set(RedisRateLimiter.BURST_CAPACITY_HEADER, String.valueOf(burstCapacity));
                        headers.set(RedisRateLimiter.REQUESTED_TOKENS_HEADER, "1");

                        if (decision.allowed()) {
                            return chain.filter(exchange);
                        }
                        metrics.recordRateLimited(routeId);
                        headers.set(HttpHeaders.RETRY_AFTER, String.valueOf(retryAfterSeconds));
                        return writeProblem(
                                exchange,
                                HttpStatus.TOO_MANY_REQUESTS,
                                "RATE_LIMITED",
                                "Rate limit exceeded for route " + routeId + "; retry after " + retryAfterSeconds + "s",
                                routeId,
                                retryAfterSeconds
                        );
                    });
        };
    }

    private Mono<BucketDecision> evaluateTokenBucket(
            String routeId,
            String key,
            int replenishRate,
            int burstCapacity
    ) {
        String prefix = "request_rate_limiter.{" + routeId + ":" + key + "}";
        List<String> keys = List.of(prefix + ".tokens", prefix + ".timestamp");
        List<String> scriptArgs = List.of(
                String.valueOf(replenishRate),
                String.valueOf(burstCapacity),
                String.valueOf(Instant.now().getEpochSecond()),
                "1"
        );
        return redisTemplate.execute(rateLimiterScript, keys, scriptArgs)
                .next()
                .map(results -> {
                    boolean allowed = results.size() >= 1 && results.get(0) == 1L;
                    long tokensLeft = results.size() >= 2 ? results.get(1) : 0L;
                    return BucketDecision.evaluated(allowed, tokensLeft);
                });
    }

    private record BucketDecision(boolean allowed, long tokensLeft, boolean redisError, boolean failClosed) {
        static BucketDecision evaluated(boolean allowed, long tokensLeft) {
            return new BucketDecision(allowed, tokensLeft, false, false);
        }

        static BucketDecision redisError(boolean failClosed) {
            return new BucketDecision(!failClosed, 0L, true, failClosed);
        }
    }

    private Mono<Void> writeProblem(
            ServerWebExchange exchange,
            HttpStatus status,
            String errorCode,
            String detail,
            String routeId,
            Integer retryAfterSeconds
    ) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(status, detail);
        problem.setType(URI.create("https://flashcart.dev/problems/" + errorCode.toLowerCase(Locale.ROOT)));
        problem.setTitle(status.getReasonPhrase());
        problem.setInstance(URI.create(exchange.getRequest().getURI().getRawPath()));
        problem.setProperty("errorCode", errorCode);
        problem.setProperty("route", routeId);
        problem.setProperty("requestId", exchange.getAttribute(RequestIdGlobalFilter.ATTR_REQUEST_ID));
        problem.setProperty("timestamp", Instant.now().toString());
        if (retryAfterSeconds != null) {
            problem.setProperty("retryAfterSeconds", retryAfterSeconds);
        }

        exchange.getResponse().setStatusCode(status);
        exchange.getResponse().getHeaders().setContentType(MediaType.APPLICATION_PROBLEM_JSON);
        try {
            byte[] bytes = objectMapper.writeValueAsBytes(problem);
            DataBuffer buffer = exchange.getResponse().bufferFactory().wrap(bytes);
            return exchange.getResponse().writeWith(Mono.just(buffer));
        } catch (Exception serializeEx) {
            return exchange.getResponse().setComplete();
        }
    }
}
