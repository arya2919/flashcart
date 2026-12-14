package com.flashcart.outbox;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

@ConfigurationProperties(prefix = "flashcart.outbox")
public record OutboxRelayProperties(
        Relay relay,
        Topic topic,
        Map<String, String> topics,
        String source,
        int schemaVersion,
        Metrics metrics
) {
    public OutboxRelayProperties {
        relay = relay != null ? relay : new Relay(true, 1000L, 1000L, 50, 5000L, 30);
        topic = topic != null ? topic : new Topic("", 3, 1, true);
        topics = topics != null ? Collections.unmodifiableMap(new LinkedHashMap<>(topics)) : Map.of();
        source = (source != null && !source.isBlank()) ? source.trim() : "flashcart-service";
        schemaVersion = schemaVersion > 0 ? schemaVersion : 1;
        metrics = metrics != null ? metrics : new Metrics("outbox.relay");
    }

    public static OutboxRelayProperties defaults(String defaultTopic, String source) {
        return new OutboxRelayProperties(
                new Relay(true, 1000L, 1000L, 50, 5000L, 30),
                new Topic(defaultTopic, 3, 1, true),
                Map.of(),
                source,
                1,
                new Metrics("outbox.relay")
        );
    }

    public record Relay(
            boolean enabled,
            long pollIntervalMs,
            long initialDelayMs,
            int batchSize,
            long sendTimeoutMs,
            int transactionTimeoutSeconds
    ) {
        public Relay {
            if (pollIntervalMs <= 0) {
                pollIntervalMs = 1000L;
            }
            if (initialDelayMs < 0) {
                initialDelayMs = 1000L;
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
            name = name != null ? name.trim() : "";
            if (partitions <= 0) {
                partitions = 3;
            }
            if (replicas <= 0) {
                replicas = 1;
            }
        }
    }

    public record Metrics(String prefix) {
        public Metrics {
            prefix = (prefix != null && !prefix.isBlank()) ? prefix.trim() : "outbox.relay";
        }
    }
}
