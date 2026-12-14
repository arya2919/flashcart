package com.flashcart.messaging;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.Map;

@ConfigurationProperties(prefix = "flashcart.messaging")
public record FlashCartMessagingProperties(
        Boolean enabled,
        Retry retry,
        Dlt dlt,
        Outage outage,
        Producer producer
) {

    public FlashCartMessagingProperties {
        if (enabled == null) {
            enabled = Boolean.TRUE;
        }
        if (retry == null) {
            retry = Retry.defaults();
        }
        if (dlt == null) {
            dlt = Dlt.defaults();
        }
        if (outage == null) {
            outage = Outage.defaults();
        }
        if (producer == null) {
            producer = Producer.defaults();
        }
    }

    public static FlashCartMessagingProperties defaults() {
        return new FlashCartMessagingProperties(
                true,
                Retry.defaults(),
                Dlt.defaults(),
                Outage.defaults(),
                Producer.defaults()
        );
    }

    public record Retry(
            int maxRetries,
            long initialIntervalMs,
            double multiplier,
            long maxIntervalMs
    ) {
        public Retry {
            if (maxRetries < 0) {
                maxRetries = 3;
            }
            if (initialIntervalMs <= 0) {
                initialIntervalMs = 1000L;
            }
            if (multiplier < 1.0) {
                multiplier = 2.0;
            }
            if (maxIntervalMs <= 0) {
                maxIntervalMs = 4000L;
            }
        }

        public static Retry defaults() {
            return new Retry(3, 1000L, 2.0, 4000L);
        }
    }

    public record Dlt(
            String topic,
            Map<String, String> topicBySource,
            Boolean pinPartition,
            long sendTimeoutMs
    ) {
        public Dlt {
            if (topicBySource == null) {
                topicBySource = Map.of();
            } else {
                topicBySource = Map.copyOf(topicBySource);
            }
            if (pinPartition == null) {
                pinPartition = Boolean.TRUE;
            }
            if (sendTimeoutMs <= 0) {
                sendTimeoutMs = 5000L;
            }
        }

        public static Dlt defaults() {
            return new Dlt("", Map.of(), true, 5000L);
        }
    }

    public record Outage(
            Boolean enabled,
            long probeIntervalMs
    ) {
        public Outage {
            if (enabled == null) {
                enabled = Boolean.TRUE;
            }
            if (probeIntervalMs <= 0) {
                probeIntervalMs = 5000L;
            }
        }

        public static Outage defaults() {
            return new Outage(true, 5000L);
        }
    }

    public record Producer(
            Boolean enforceSafeDefaults,
            int requestTimeoutMs,
            int deliveryTimeoutMs,
            int maxBlockMs,
            int maxInFlightRequestsPerConnection
    ) {
        public Producer {
            if (enforceSafeDefaults == null) {
                enforceSafeDefaults = Boolean.TRUE;
            }
            if (requestTimeoutMs <= 0) {
                requestTimeoutMs = 5000;
            }
            if (deliveryTimeoutMs <= 0) {
                deliveryTimeoutMs = 10000;
            }
            if (maxBlockMs <= 0) {
                maxBlockMs = 5000;
            }
            if (maxInFlightRequestsPerConnection <= 0 || maxInFlightRequestsPerConnection > 5) {
                maxInFlightRequestsPerConnection = 5;
            }
        }

        public static Producer defaults() {
            return new Producer(true, 5000, 10000, 5000, 5);
        }
    }
}
