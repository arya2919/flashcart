package com.flashcart.gateway.filter;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.gateway.config.GatewayProperties;
import com.flashcart.gateway.ratelimit.TrustedRateLimitKeyResolver;
import com.flashcart.gateway.session.SignedSessionCodec;
import org.springframework.core.Ordered;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.HttpCookie;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseCookie;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.Locale;
import java.util.Set;

/**
 * Enforces server-issued HMAC-signed anonymous sessions and defense-in-depth CSRF checks
 * for public demo deployments (active only when session.enabled=true and
 * identity.allow-unverified-user-header=false).
 */
@Component
public class AnonymousSessionWebFilter implements WebFilter, Ordered {

    public static final String ATTR_SESSION_EXPIRES_AT = "flashcart.sessionExpiresAt";
    private static final Set<HttpMethod> MUTATING_METHODS = Set.of(
            HttpMethod.POST, HttpMethod.PUT, HttpMethod.PATCH, HttpMethod.DELETE
    );

    private final GatewayProperties properties;
    private final SignedSessionCodec codec;
    private final ObjectMapper objectMapper;

    public AnonymousSessionWebFilter(
            GatewayProperties properties,
            SignedSessionCodec codec,
            ObjectMapper objectMapper
    ) {
        this.properties = properties;
        this.codec = codec;
        this.objectMapper = objectMapper;
    }

    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE + 20;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        if (!isActive()) {
            return chain.filter(exchange);
        }

        ServerHttpRequest request = exchange.getRequest();
        if (request.getMethod() == HttpMethod.OPTIONS) {
            return chain.filter(exchange);
        }

        String rawPath = request.getURI().getRawPath();
        if (rawPath == null || (!rawPath.equals("/api") && !rawPath.startsWith("/api/"))) {
            return chain.filter(exchange);
        }

        if (isMutating(request.getMethod()) && isCrossSiteCsrfViolation(request)) {
            return writeCsrfProblem(exchange);
        }

        Instant now = Instant.now();
        String cookieName = properties.session().cookieName();
        HttpCookie cookie = request.getCookies().getFirst(cookieName);
        var verified = cookie != null ? codec.verifyToken(cookie.getValue(), now) : java.util.Optional.<SignedSessionCodec.VerifiedSession>empty();

        String sessionId;
        Instant expiresAt;
        if (verified.isPresent()) {
            sessionId = verified.get().sessionId();
            expiresAt = verified.get().expiresAt();
        } else {
            SignedSessionCodec.IssuedSession issued = codec.issueSession(now);
            sessionId = issued.sessionId();
            expiresAt = issued.expiresAt();
            ResponseCookie responseCookie = ResponseCookie.from(cookieName, issued.token())
                    .httpOnly(true)
                    .secure(isSecureRequest(request))
                    .sameSite("Lax")
                    .path("/api")
                    .maxAge(Duration.ofSeconds(properties.session().ttlSeconds()))
                    .build();
            exchange.getResponse().addCookie(responseCookie);
        }

        exchange.getAttributes().put(TrustedRateLimitKeyResolver.ATTR_VERIFIED_USER_ID, sessionId);
        exchange.getAttributes().put(ATTR_SESSION_EXPIRES_AT, expiresAt);

        ServerHttpRequest mutated = request.mutate()
                .headers(headers -> headers.set(EdgeAccessControlFilter.HEADER_USER_ID, sessionId))
                .build();
        return chain.filter(exchange.mutate().request(mutated).build());
    }

    private boolean isActive() {
        return codec.isEnabled() && !Boolean.TRUE.equals(properties.identity().allowUnverifiedUserHeader());
    }

    private boolean isMutating(HttpMethod method) {
        return method != null && MUTATING_METHODS.contains(method);
    }

    private boolean isCrossSiteCsrfViolation(ServerHttpRequest request) {
        String fetchSite = request.getHeaders().getFirst("Sec-Fetch-Site");
        if (fetchSite != null && "cross-site".equalsIgnoreCase(fetchSite.trim())) {
            return true;
        }
        String origin = request.getHeaders().getFirst(HttpHeaders.ORIGIN);
        if (origin == null || origin.isBlank()) {
            return false;
        }
        String normalizedOrigin = normalizeOrigin(origin);
        if (normalizedOrigin == null) {
            return true;
        }
        for (String allowed : properties.session().allowedOrigins()) {
            String normalizedAllowed = normalizeOrigin(allowed);
            if (normalizedAllowed != null && normalizedAllowed.equalsIgnoreCase(normalizedOrigin)) {
                return false;
            }
        }
        String selfOrigin = resolveSelfOrigin(request);
        return selfOrigin == null || !selfOrigin.equalsIgnoreCase(normalizedOrigin);
    }

    private String resolveSelfOrigin(ServerHttpRequest request) {
        String forwardedProto = request.getHeaders().getFirst("X-Forwarded-Proto");
        String scheme = (forwardedProto != null && !forwardedProto.isBlank())
                ? forwardedProto.split(",")[0].trim().toLowerCase(Locale.ROOT)
                : (request.getURI().getScheme() != null ? request.getURI().getScheme().toLowerCase(Locale.ROOT) : "http");

        String forwardedHost = request.getHeaders().getFirst("X-Forwarded-Host");
        String host = (forwardedHost != null && !forwardedHost.isBlank())
                ? forwardedHost.split(",")[0].trim()
                : request.getHeaders().getFirst(HttpHeaders.HOST);
        if (host == null || host.isBlank()) {
            return null;
        }
        return normalizeOrigin(scheme + "://" + host);
    }

    private String normalizeOrigin(String raw) {
        try {
            URI uri = URI.create(raw.trim());
            if (uri.getScheme() == null || uri.getHost() == null) {
                return null;
            }
            String scheme = uri.getScheme().toLowerCase(Locale.ROOT);
            String host = uri.getHost().toLowerCase(Locale.ROOT);
            int port = uri.getPort();
            boolean defaultPort = (port == -1)
                    || ("http".equals(scheme) && port == 80)
                    || ("https".equals(scheme) && port == 443);
            return defaultPort ? (scheme + "://" + host) : (scheme + "://" + host + ":" + port);
        } catch (IllegalArgumentException ex) {
            return null;
        }
    }

    private boolean isSecureRequest(ServerHttpRequest request) {
        if (Boolean.TRUE.equals(properties.session().cookieSecure())) {
            return true;
        }
        String forwardedProto = request.getHeaders().getFirst("X-Forwarded-Proto");
        if (forwardedProto != null && "https".equalsIgnoreCase(forwardedProto.split(",")[0].trim())) {
            return true;
        }
        return "https".equalsIgnoreCase(request.getURI().getScheme());
    }

    private Mono<Void> writeCsrfProblem(ServerWebExchange exchange) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(
                HttpStatus.FORBIDDEN,
                "Cross-site mutating request rejected by CSRF origin policy"
        );
        problem.setType(URI.create("https://flashcart.dev/problems/csrf_origin_rejected"));
        problem.setTitle(HttpStatus.FORBIDDEN.getReasonPhrase());
        problem.setInstance(URI.create(exchange.getRequest().getURI().getRawPath()));
        problem.setProperty("errorCode", "CSRF_ORIGIN_REJECTED");
        problem.setProperty("requestId", exchange.getAttribute(RequestIdGlobalFilter.ATTR_REQUEST_ID));
        problem.setProperty("timestamp", Instant.now().toString());

        exchange.getResponse().setStatusCode(HttpStatus.FORBIDDEN);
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
