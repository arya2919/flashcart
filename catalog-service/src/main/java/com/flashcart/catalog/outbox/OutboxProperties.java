package com.flashcart.catalog.outbox;

import com.flashcart.common.event.catalog.CatalogEventContract;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "flashcart.outbox")
public record OutboxProperties(
        Relay relay,
        Topic topic
) {
    public OutboxProperties {
        relay = relay != null ? relay : new Relay(true, 1000L, 50, 5000L, 30);
        topic = topic != null ? topic : new Topic(CatalogEventContract.TOPIC_PRODUCT_V1, 3, 1, true);
    }

    public record Relay(
            boolean enabled,
            long pollIntervalMs,
            int batchSize,
            long sendTimeoutMs,
            int transactionTimeoutSeconds
    ) {
        public Relay {
            if (pollIntervalMs <= 0) {
                pollIntervalMs = 1000L;
            }
            if (batchSize <= 0) {
                batchSize = 50;
            }
            if (sendTimeoutMs <= 0) {
                sendTimeoutMs = 5000L;
            }
            if (transactionTimeoutSeconds <= 0) {
                transactionTimeoutSeconds = 30;
            }
        }
    }

    public record Topic(
            String name,
            int partitions,
            int replicas,
            boolean autoCreate
    ) {
        public Topic {
            if (name == null || name.isBlank()) {
                name = CatalogEventContract.TOPIC_PRODUCT_V1;
            }
            if (partitions <= 0) {
                partitions = 3;
            }
            if (replicas <= 0) {
                replicas = 1;
            }
        }
    }
}
