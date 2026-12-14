package com.flashcart.gateway.api;

import com.flashcart.gateway.config.GatewayProperties;
import com.flashcart.gateway.filter.AnonymousSessionWebFilter;
import com.flashcart.gateway.ratelimit.TrustedRateLimitKeyResolver;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.time.Instant;

/**
 * Exposes non-secret session metadata so the storefront and Engineering Lab know whether
 * identity is managed via a server-issued signed HttpOnly cookie or local-dev header pass-through.
 */
@RestController
public class SessionController {

    private final GatewayProperties properties;

    public SessionController(GatewayProperties properties) {
        this.properties = properties;
    }

    @GetMapping("/api/session")
    public Mono<SessionResponse> currentSession(ServerWebExchange exchange) {
        boolean allowLocal = Boolean.TRUE.equals(properties.identity().allowUnverifiedUserHeader());
        boolean signedEnabled = Boolean.TRUE.equals(properties.session().enabled());

        if (signedEnabled && !allowLocal) {
            String userId = exchange.getAttribute(TrustedRateLimitKeyResolver.ATTR_VERIFIED_USER_ID);
            Instant expiresAt = exchange.getAttribute(AnonymousSessionWebFilter.ATTR_SESSION_EXPIRES_AT);
            return Mono.just(new SessionResponse(
                    userId,
                    "ANONYMOUS_SIGNED_COOKIE",
                    false,
                    expiresAt != null ? expiresAt.toString() : null
            ));
        }

        if (allowLocal) {
            return Mono.just(new SessionResponse(null, "LOCAL_DEV", true, null));
        }

        return Mono.just(new SessionResponse(null, "DISABLED", false, null));
    }

    public record SessionResponse(
            String userId,
            String authMode,
            boolean editable,
            String expiresAt
    ) {
    }
}
