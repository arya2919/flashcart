package com.flashcart.gateway.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;
import org.springframework.context.annotation.Configuration;

import java.util.List;

@ConfigurationProperties(prefix = "flashcart.gateway")
public record GatewayProperties(
        Services services,
        Identity identity,
        RateLimit rateLimit,
        Session session,
        PublicDemo publicDemo
) {

    @ConstructorBinding
    public GatewayProperties {
        if (services == null) {
            services = Services.defaults();
        }
        if (identity == null) {
            identity = new Identity(Boolean.FALSE);
        }
        if (rateLimit == null) {
            rateLimit = RateLimit.defaults();
        }
        if (session == null) {
            session = Session.defaults();
        }
        if (publicDemo == null) {
            publicDemo = PublicDemo.defaults();
        }
    }

    public GatewayProperties(Services services, Identity identity, RateLimit rateLimit) {
        this(services, identity, rateLimit, Session.defaults(), PublicDemo.defaults());
    }

    public record Services(
            String catalogUrl,
            String searchUrl,
            String cartUrl,
            String orderUrl
    ) {
        public Services {
            if (catalogUrl == null || catalogUrl.isBlank()) {
                catalogUrl = "http://127.0.0.1:8081";
            }
            if (searchUrl == null || searchUrl.isBlank()) {
                searchUrl = "http://127.0.0.1:8082";
            }
            if (cartUrl == null || cartUrl.isBlank()) {
                cartUrl = "http://127.0.0.1:8083";
            }
            if (orderUrl == null || orderUrl.isBlank()) {
                orderUrl = "http://127.0.0.1:8085";
            }
        }

        public static Services defaults() {
            return new Services(
                    "http://127.0.0.1:8081",
                    "http://127.0.0.1:8082",
                    "http://127.0.0.1:8083",
                    "http://127.0.0.1:8085"
            );
        }
    }

    public record Identity(Boolean allowUnverifiedUserHeader) {
        public Identity {
            if (allowUnverifiedUserHeader == null) {
                allowUnverifiedUserHeader = Boolean.FALSE;
            }
        }
    }

    public record Session(
            Boolean enabled,
            String signingSecret,
            String cookieName,
            long ttlSeconds,
            Boolean cookieSecure,
            List<String> allowedOrigins
    ) {
        public Session {
            if (enabled == null) {
                enabled = Boolean.FALSE;
            }
            if (signingSecret == null) {
                signingSecret = "";
            }
            if (cookieName == null || cookieName.isBlank()) {
                cookieName = "fc_session";
            }
            if (ttlSeconds <= 0) {
                ttlSeconds = 86_400L;
            }
            if (cookieSecure == null) {
                cookieSecure = Boolean.FALSE;
            }
            if (allowedOrigins == null) {
                allowedOrigins = List.of();
            } else {
                allowedOrigins = allowedOrigins.stream()
                        .filter(s -> s != null && !s.isBlank())
                        .map(String::trim)
                        .toList();
            }
        }

        public static Session defaults() {
            return new Session(false, "", "fc_session", 86_400L, false, List.of());
        }
    }

    public record PublicDemo(
            Boolean allowCatalogWrites,
            int maxConcurrentOrderCreatesPerUser
    ) {
        public PublicDemo {
            if (allowCatalogWrites == null) {
                allowCatalogWrites = Boolean.TRUE;
            }
            if (maxConcurrentOrderCreatesPerUser <= 0) {
                maxConcurrentOrderCreatesPerUser = 2;
            }
        }

        public static PublicDemo defaults() {
            return new PublicDemo(true, 2);
        }
    }

    public record RateLimit(
            Boolean enabled,
            long redisTimeoutMs,
            List<String> trustedProxies,
            TierPolicy read,
            TierPolicy orderCreate,
            TierPolicy cartWrite,
            TierPolicy catalogWrite,
            TierPolicy sseStream
    ) {
        @ConstructorBinding
        public RateLimit {
            if (enabled == null) {
                enabled = Boolean.TRUE;
            }
            if (redisTimeoutMs <= 0) {
                redisTimeoutMs = 250L;
            }
            if (trustedProxies == null) {
                trustedProxies = List.of();
            } else {
                trustedProxies = trustedProxies.stream()
                        .filter(s -> s != null && !s.isBlank())
                        .map(String::trim)
                        .toList();
            }
            if (read == null) {
                read = new TierPolicy(20, 40, Boolean.FALSE);
            }
            if (orderCreate == null) {
                orderCreate = new TierPolicy(2, 5, Boolean.TRUE);
            }
            if (cartWrite == null) {
                cartWrite = new TierPolicy(10, 20, Boolean.FALSE);
            }
            if (catalogWrite == null) {
                catalogWrite = new TierPolicy(5, 10, Boolean.TRUE);
            }
            if (sseStream == null) {
                sseStream = new TierPolicy(5, 10, Boolean.FALSE);
            }
        }

        public RateLimit(
                Boolean enabled,
                long redisTimeoutMs,
                List<String> trustedProxies,
                TierPolicy read,
                TierPolicy orderCreate,
                TierPolicy cartWrite,
                TierPolicy catalogWrite
        ) {
            this(enabled, redisTimeoutMs, trustedProxies, read, orderCreate, cartWrite, catalogWrite,
                    new TierPolicy(5, 10, false));
        }

        public static RateLimit defaults() {
            return new RateLimit(
                    true,
                    250L,
                    List.of(),
                    new TierPolicy(20, 40, false),
                    new TierPolicy(2, 5, true),
                    new TierPolicy(10, 20, false),
                    new TierPolicy(5, 10, true),
                    new TierPolicy(5, 10, false)
            );
        }
    }

    public record TierPolicy(
            int replenishRate,
            int burstCapacity,
            Boolean failClosed
    ) {
        public TierPolicy {
            if (replenishRate <= 0) {
                replenishRate = 1;
            }
            if (burstCapacity < replenishRate) {
                burstCapacity = Math.max(1, burstCapacity);
            }
            if (failClosed == null) {
                failClosed = Boolean.FALSE;
            }
        }
    }

    @Configuration
    @EnableConfigurationProperties(GatewayProperties.class)
    static class GatewayPropertiesConfig {
    }
}
