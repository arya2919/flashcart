package com.flashcart.payment.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;

@ConfigurationProperties(prefix = "flashcart.payment")
public record PaymentProperties(
        Gateway gateway,
        Reconciliation reconciliation
) {
    public PaymentProperties {
        gateway = gateway != null ? gateway : new Gateway("http://127.0.0.1:8086/sim-gateway", 1000, 2000);
        reconciliation = reconciliation != null ? reconciliation : new Reconciliation(true, 15_000L, 15_000L, 50, 30L, 30L, 10);
    }

    public record Gateway(
            String baseUrl,
            int connectTimeoutMs,
            int readTimeoutMs
    ) {
        public Gateway {
            baseUrl = (baseUrl != null && !baseUrl.isBlank()) ? baseUrl.trim() : "http://127.0.0.1:8086/sim-gateway";
            connectTimeoutMs = connectTimeoutMs > 0 ? connectTimeoutMs : 1000;
            readTimeoutMs = readTimeoutMs > 0 ? readTimeoutMs : 2000;
        }
    }

    public record Reconciliation(
            boolean enabled,
            long pollIntervalMs,
            long initialDelayMs,
            int batchSize,
            long staleInitiatedSeconds,
            long leaseSeconds,
            int maxBatchesPerRun
    ) {
        public Reconciliation {
            pollIntervalMs = pollIntervalMs > 0 ? pollIntervalMs : 15_000L;
            initialDelayMs = initialDelayMs >= 0 ? initialDelayMs : 15_000L;
            batchSize = batchSize > 0 ? Math.min(batchSize, 500) : 50;
            staleInitiatedSeconds = staleInitiatedSeconds > 0 ? staleInitiatedSeconds : 30L;
            leaseSeconds = leaseSeconds > 0 ? leaseSeconds : 30L;
            maxBatchesPerRun = maxBatchesPerRun > 0 ? Math.min(maxBatchesPerRun, 100) : 10;
        }
    }

    @Configuration
    @EnableConfigurationProperties(PaymentProperties.class)
    static class PaymentPropertiesConfig {
    }
}
