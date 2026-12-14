package com.flashcart.catalog.seed;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "flashcart.seed")
public record SeedProperties(
        boolean enabled,
        int categoryCount,
        int productCount,
        int batchSize,
        boolean exitAfterSeed
) {
    public SeedProperties {
        if (categoryCount <= 0) {
            categoryCount = 50;
        }
        if (productCount <= 0) {
            productCount = 10_000;
        }
        if (batchSize <= 0) {
            batchSize = 500;
        }
    }
}
