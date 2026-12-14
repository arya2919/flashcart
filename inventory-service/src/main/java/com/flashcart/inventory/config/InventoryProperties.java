package com.flashcart.inventory.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;

@ConfigurationProperties(prefix = "flashcart.inventory")
public record InventoryProperties(
        long reservationTtlMinutes,
        Expiry expiry
) {
    public InventoryProperties {
        reservationTtlMinutes = reservationTtlMinutes > 0 ? reservationTtlMinutes : 15L;
        expiry = expiry != null ? expiry : new Expiry(true, 15_000L, 100, 20);
    }

    public static InventoryProperties withDefaultExpiry(long reservationTtlMinutes) {
        return new InventoryProperties(reservationTtlMinutes, new Expiry(true, 15_000L, 100, 20));
    }

    public record Expiry(
            boolean enabled,
            long pollIntervalMs,
            int batchSize,
            int maxBatchesPerRun
    ) {
        public Expiry {
            pollIntervalMs = pollIntervalMs > 0 ? pollIntervalMs : 15_000L;
            batchSize = batchSize > 0 ? Math.min(batchSize, 1000) : 100;
            maxBatchesPerRun = maxBatchesPerRun > 0 ? Math.min(maxBatchesPerRun, 500) : 20;
        }
    }

    @Configuration
    @EnableConfigurationProperties(InventoryProperties.class)
    static class InventoryPropertiesConfig {
    }
}
