package com.flashcart.gateway.filter;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import java.util.UUID;
import java.util.regex.Pattern;

@Component
public class RequestIdGlobalFilter implements WebFilter, Ordered {

    public static final String HEADER_REQUEST_ID = "X-Request-Id";
    public static final String ATTR_REQUEST_ID = "flashcart.requestId";

    private static final Logger log = LoggerFactory.getLogger(RequestIdGlobalFilter.class);
    private static final Pattern VALID_REQUEST_ID = Pattern.compile("^[A-Za-z0-9._-]{1,64}$");

    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        String incoming = exchange.getRequest().getHeaders().getFirst(HEADER_REQUEST_ID);
        String requestId = (incoming != null && VALID_REQUEST_ID.matcher(incoming).matches())
                ? incoming
                : UUID.randomUUID().toString();

        exchange.getAttributes().put(ATTR_REQUEST_ID, requestId);

        ServerHttpRequest mutatedRequest = exchange.getRequest().mutate()
                .headers(headers -> headers.set(HEADER_REQUEST_ID, requestId))
                .build();
        ServerWebExchange mutatedExchange = exchange.mutate().request(mutatedRequest).build();
        mutatedExchange.getResponse().getHeaders().set(HEADER_REQUEST_ID, requestId);

        long startNanos = System.nanoTime();
        String method = mutatedRequest.getMethod().name();
        String path = mutatedRequest.getURI().getRawPath();

        return chain.filter(mutatedExchange)
                .doFinally(signalType -> {
                    long durationMs = (System.nanoTime() - startNanos) / 1_000_000L;
                    var status = mutatedExchange.getResponse().getStatusCode();
                    int statusCode = status != null ? status.value() : 0;
                    log.info(
                            "[requestId={}] method={} path={} status={} durationMs={}",
                            requestId, method, path, statusCode, durationMs
                    );
                });
    }
}
