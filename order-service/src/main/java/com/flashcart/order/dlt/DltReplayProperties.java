package com.flashcart.order.dlt;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;

@ConfigurationProperties(prefix = "flashcart.order")
public record DltReplayProperties(
        Admin admin,
        DltReplay dltReplay
) {

    public DltReplayProperties {
        if (admin == null) {
            admin = new Admin("");
        }
        if (dltReplay == null) {
            dltReplay = DltReplay.defaults();
        }
    }

    public static DltReplayProperties defaults(String adminToken) {
        return new DltReplayProperties(new Admin(adminToken), DltReplay.defaults());
    }

    public record Admin(String token) {
        public Admin {
            if (token == null) {
                token = "";
            }
        }
    }

    public record DltReplay(
            int maxBatchSize,
            int defaultBatchSize,
            int defaultRateLimitPerSecond,
            int maxRateLimitPerSecond,
            int maxReplayCount,
            long sendTimeoutMs,
            long pollTimeoutMs
    ) {
        public DltReplay {
            if (maxBatchSize <= 0) {
                maxBatchSize = 500;
            }
            if (defaultBatchSize <= 0 || defaultBatchSize > maxBatchSize) {
                defaultBatchSize = Math.min(50, maxBatchSize);
            }
            if (maxRateLimitPerSecond <= 0) {
                maxRateLimitPerSecond = 200;
            }
            if (defaultRateLimitPerSecond <= 0 || defaultRateLimitPerSecond > maxRateLimitPerSecond) {
                defaultRateLimitPerSecond = Math.min(50, maxRateLimitPerSecond);
            }
            if (maxReplayCount <= 0) {
                maxReplayCount = 5;
            }
            if (sendTimeoutMs <= 0) {
                sendTimeoutMs = 5000L;
            }
            if (pollTimeoutMs <= 0) {
                pollTimeoutMs = 1000L;
            }
        }

        public static DltReplay defaults() {
            return new DltReplay(500, 50, 50, 200, 5, 5000L, 1000L);
        }
    }

    @Configuration
    @EnableConfigurationProperties(DltReplayProperties.class)
    static class DltReplayPropertiesConfig {
    }
}
