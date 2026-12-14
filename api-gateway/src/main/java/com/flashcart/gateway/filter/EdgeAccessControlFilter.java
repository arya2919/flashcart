package com.flashcart.gateway.filter;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.gateway.config.GatewayProperties;
import com.flashcart.gateway.metrics.GatewayMetrics;
import org.springframework.core.Ordered;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Enforces fail-closed edge boundaries:
 * 1. Blocks internal, admin, payment, inventory, and downstream actuator paths with 403 ProblemDetail.
 * 2. Strips internal/admin credential headers from all public requests.
 * 3. Strips untrusted client X-User-Id headers unless local-dev pass-through is explicitly enabled.
 */
@Component
public class EdgeAccessControlFilter implements WebFilter, Ordered {

    public static final String HEADER_USER_ID = "X-User-Id";
    public static final String HEADER_ADMIN_TOKEN = "X-Admin-Token";
    public static final String HEADER_INTERNAL_TOKEN = "X-Internal-Token";

    private static final Pattern VALID_USER_ID = Pattern.compile("^[A-Za-z0-9._-]{1,64}$");
    private static final Set<HttpMethod> WRITE_METHODS = Set.of(
            HttpMethod.POST, HttpMethod.PUT, HttpMethod.PATCH, HttpMethod.DELETE
    );

    private final GatewayProperties properties;
    private final GatewayMetrics metrics;
    private final ObjectMapper objectMapper;

    public EdgeAccessControlFilter(
            GatewayProperties properties,
            GatewayMetrics metrics,
            ObjectMapper objectMapper
    ) {
        this.properties = properties;
        this.metrics = metrics;
        this.objectMapper = objectMapper;
    }

    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE + 10;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        ServerHttpRequest request = exchange.getRequest();
        if (request.getMethod() == HttpMethod.OPTIONS) {
            return chain.filter(exchange);
        }

        String rawPath = request.getURI().getRawPath();
        String normalizedPath = normalizePath(rawPath);

        String blockedCategory = matchBlockedCategory(normalizedPath);
        if (blockedCategory == null
                && !Boolean.TRUE.equals(properties.publicDemo().allowCatalogWrites())
                && isCatalogWrite(request.getMethod(), normalizedPath)) {
            blockedCategory = "catalog-write";
        }
        if (blockedCategory != null) {
            metrics.recordBlocked(blockedCategory);
            return writeProblem(
                    exchange,
                    HttpStatus.FORBIDDEN,
                    "ENDPOINT_FORBIDDEN",
                    "Public access to " + blockedCategory + " endpoints is blocked at the API gateway"
            );
        }

        boolean allowLocalUserHeader = Boolean.TRUE.equals(properties.identity().allowUnverifiedUserHeader());
        String incomingUserId = request.getHeaders().getFirst(HEADER_USER_ID);
        if (allowLocalUserHeader && incomingUserId != null && !incomingUserId.isBlank()
                && !VALID_USER_ID.matcher(incomingUserId).matches()) {
            return writeProblem(
                    exchange,
                    HttpStatus.BAD_REQUEST,
                    "INVALID_USER_ID",
                    "X-User-Id must match ^[A-Za-z0-9._-]{1,64}$"
            );
        }

        ServerHttpRequest sanitized = request.mutate()
                .headers(headers -> {
                    headers.remove(HEADER_ADMIN_TOKEN);
                    headers.remove(HEADER_INTERNAL_TOKEN);
                    if (!allowLocalUserHeader) {
                        headers.remove(HEADER_USER_ID);
                    }
                })
                .build();

        return chain.filter(exchange.mutate().request(sanitized).build());
    }

    static String normalizePath(String rawPath) {
        if (rawPath == null) {
            return "";
        }
        String decoded;
        try {
            decoded = URLDecoder.decode(rawPath, StandardCharsets.UTF_8);
        } catch (IllegalArgumentException ex) {
            decoded = rawPath;
        }
        return decoded.replaceAll("/{2,}", "/").toLowerCase(Locale.ROOT);
    }

    static boolean isCatalogWrite(HttpMethod method, String normalizedPath) {
        if (method == null || !WRITE_METHODS.contains(method)) {
            return false;
        }
        return normalizedPath.equals("/api/catalog")
                || normalizedPath.startsWith("/api/catalog/")
                || normalizedPath.equals("/catalog")
                || normalizedPath.startsWith("/catalog/");
    }

    static String matchBlockedCategory(String path) {
        if (path.contains("..")) {
            return "internal";
        }
        if (path.equals("/internal") || path.startsWith("/internal/") || path.contains("/internal/")) {
            return "internal";
        }
        if (path.equals("/admin") || path.startsWith("/admin/") || path.contains("/admin/")) {
            return "admin";
        }
        if ((path.startsWith("/orders/") || path.startsWith("/api/orders/"))
                && (path.endsWith("/timeline") || path.contains("/timeline/"))) {
            return "admin";
        }
        if (path.equals("/payment") || path.startsWith("/payment/")
                || path.equals("/payments") || path.startsWith("/payments/")
                || path.equals("/sim-gateway") || path.startsWith("/sim-gateway/")
                || path.equals("/api/payment") || path.startsWith("/api/payment/")
                || path.equals("/api/payments") || path.startsWith("/api/payments/")
                || path.equals("/api/sim-gateway") || path.startsWith("/api/sim-gateway/")) {
            return "payment";
        }
        if (path.equals("/inventory") || path.startsWith("/inventory/")
                || path.equals("/api/inventory") || path.startsWith("/api/inventory/")) {
            return "inventory";
        }
        if (path.startsWith("/api/") && (path.endsWith("/actuator") || path.contains("/actuator/"))) {
            return "actuator";
        }
        return null;
    }

    private Mono<Void> writeProblem(
            ServerWebExchange exchange,
            HttpStatus status,
            String errorCode,
            String detail
    ) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(status, detail);
        problem.setType(URI.create("https://flashcart.dev/problems/" + errorCode.toLowerCase(Locale.ROOT)));
        problem.setTitle(status.getReasonPhrase());
        problem.setInstance(URI.create(exchange.getRequest().getURI().getRawPath()));
        problem.setProperty("errorCode", errorCode);
        problem.setProperty("requestId", exchange.getAttribute(RequestIdGlobalFilter.ATTR_REQUEST_ID));
        problem.setProperty("timestamp", Instant.now().toString());

        exchange.getResponse().setStatusCode(status);
        exchange.getResponse().getHeaders().setContentType(MediaType.APPLICATION_PROBLEM_JSON);
        try {
            byte[] bytes = objectMapper.writeValueAsBytes(problem);
            DataBuffer buffer = exchange.getResponse().bufferFactory().wrap(bytes);
            return exchange.getResponse().writeWith(Mono.just(buffer));
        } catch (Exception ex) {
            return exchange.getResponse().setComplete();
        }
    }
}
