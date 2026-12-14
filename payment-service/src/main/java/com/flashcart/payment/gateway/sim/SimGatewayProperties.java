package com.flashcart.payment.gateway.sim;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;

@ConfigurationProperties(prefix = "flashcart.payment.sim-gateway")
public record SimGatewayProperties(
        SimOutcomeMode defaultMode,
        int minLatencyMs,
        int maxLatencyMs,
        long timeoutResponseDelayMs,
        String adminToken
) {
    public SimGatewayProperties {
        defaultMode = defaultMode != null ? defaultMode : SimOutcomeMode.SUCCESS;
        minLatencyMs = Math.max(0, minLatencyMs);
        maxLatencyMs = Math.max(minLatencyMs, maxLatencyMs);
        timeoutResponseDelayMs = Math.max(0L, timeoutResponseDelayMs);
        adminToken = adminToken != null ? adminToken : "";
    }

    @Configuration
    @Profile("sim-gateway")
    @EnableConfigurationProperties(SimGatewayProperties.class)
    static class SimGatewayPropertiesConfig {
    }
}
