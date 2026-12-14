package com.flashcart.order.sse;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;

@ConfigurationProperties(prefix = "flashcart.order.sse")
public record OrderSseProperties(
        long timeoutMs,
        long heartbeatIntervalMs,
        int maxConnectionsPerUserOrder,
        int maxConnectionsPerUser,
        int maxGlobalConnections,
        int maxQueueSize
) {
    public OrderSseProperties {
        if (timeoutMs <= 0) {
            timeoutMs = 300_000L;
        }
        if (heartbeatIntervalMs <= 0) {
            heartbeatIntervalMs = 15_000L;
        }
        if (maxConnectionsPerUserOrder <= 0) {
            maxConnectionsPerUserOrder = 3;
        }
        if (maxConnectionsPerUser <= 0) {
            maxConnectionsPerUser = 10;
        }
        if (maxGlobalConnections <= 0) {
            maxGlobalConnections = 1_000;
        }
        if (maxQueueSize <= 0) {
            maxQueueSize = 32;
        }
    }

    public static OrderSseProperties defaults() {
        return new OrderSseProperties(300_000L, 15_000L, 3, 10, 1_000, 32);
    }

    @Configuration
    @EnableConfigurationProperties(OrderSseProperties.class)
    public static class Config {
    }
}
