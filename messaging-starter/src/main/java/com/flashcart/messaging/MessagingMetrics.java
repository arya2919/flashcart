package com.flashcart.messaging;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.TimeUnit;

public class MessagingMetrics {

    public static final String METRIC_RECORDS = "messaging.consumer.records";
    public static final String METRIC_DURATION = "messaging.consumer.duration";
    public static final String METRIC_RETRIES = "messaging.consumer.retries";
    public static final String METRIC_DLT = "messaging.consumer.dlt";
    public static final String METRIC_OUTAGE_PAUSES = "messaging.consumer.outage.pauses";
    public static final String METRIC_LAG = "messaging.consumer.lag";

    private final MeterRegistry meterRegistry;

    public MessagingMetrics(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;
    }

    public void recordProcessed(String topic, String outcome, long durationNanos) {
        String safeTopic = safeTag(topic);
        Counter.builder(METRIC_RECORDS)
                .description("Total Kafka records handled by messaging-starter consumers")
                .tag("topic", safeTopic)
                .tag("outcome", safeTag(outcome))
                .register(meterRegistry)
                .increment();
        if (durationNanos >= 0L) {
            Timer.builder(METRIC_DURATION)
                    .description("Processing duration of Kafka consumer records")
                    .tag("topic", safeTopic)
                    .register(meterRegistry)
                    .record(durationNanos, TimeUnit.NANOSECONDS);
        }
    }

    public void recordRetry(String topic) {
        Counter.builder(METRIC_RETRIES)
                .description("Total Kafka consumer retry attempts before recovery or pause")
                .tag("topic", safeTag(topic))
                .register(meterRegistry)
                .increment();
    }

    public void recordDltPublished(String topic, String dltTopic) {
        Counter.builder(METRIC_DLT)
                .description("Total poison Kafka records successfully published to DLT")
                .tag("topic", safeTag(topic))
                .tag("dltTopic", safeTag(dltTopic))
                .register(meterRegistry)
                .increment();
    }

    public void recordOutagePause(String listenerId) {
        Counter.builder(METRIC_OUTAGE_PAUSES)
                .description("Total Kafka listener container pauses triggered by prolonged infrastructure outages")
                .tag("listener", safeTag(listenerId))
                .register(meterRegistry)
                .increment();
    }

    public void recordConsumerLag(String topic, long recordTimestampMillis) {
        if (recordTimestampMillis <= 0L) {
            return;
        }
        long lagMs = Math.max(0L, Instant.now().toEpochMilli() - recordTimestampMillis);
        Timer.builder(METRIC_LAG)
                .description("End-to-end age of Kafka records when processed by consumer")
                .tag("topic", safeTag(topic))
                .register(meterRegistry)
                .record(Duration.ofMillis(lagMs));
    }

    private static String safeTag(String value) {
        return (value == null || value.isBlank()) ? "unknown" : value;
    }
}
