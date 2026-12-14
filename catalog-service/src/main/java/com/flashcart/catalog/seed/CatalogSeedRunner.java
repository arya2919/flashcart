package com.flashcart.catalog.seed;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

@Component
@Profile("seed")
@ConditionalOnProperty(name = "flashcart.seed.enabled", havingValue = "true")
public class CatalogSeedRunner implements CommandLineRunner {

    private static final Logger log = LoggerFactory.getLogger(CatalogSeedRunner.class);

    private final CatalogSeedService seedService;
    private final SeedProperties properties;
    private final ConfigurableApplicationContext applicationContext;

    public CatalogSeedRunner(
            CatalogSeedService seedService,
            SeedProperties properties,
            ConfigurableApplicationContext applicationContext
    ) {
        this.seedService = seedService;
        this.properties = properties;
        this.applicationContext = applicationContext;
    }

    @Override
    public void run(String... args) {
        log.info(
                "Starting catalog seed profile: categories={}, products={}, batchSize={}",
                properties.categoryCount(), properties.productCount(), properties.batchSize()
        );
        SeedResult result = seedService.seed(
                properties.categoryCount(),
                properties.productCount(),
                properties.batchSize()
        );

        System.out.printf(
                "=== FlashCart Catalog Seed Summary ===%n"
                        + "Database:            %s%n"
                        + "Categories inserted: %d (skipped: %d)%n"
                        + "Products inserted:   %d (skipped: %d, conflicted: %d)%n"
                        + "Outbox inserted:     %d%n"
                        + "Elapsed time:        %d ms (%.2f s)%n"
                        + "Throughput:          %.1f products/sec (%.1f total rows/sec)%n",
                result.databaseName(),
                result.categoriesInserted(),
                result.categoriesSkipped(),
                result.productsInserted(),
                result.productsSkipped(),
                result.productsConflicted(),
                result.outboxEventsInserted(),
                result.elapsedMillis(),
                result.elapsedMillis() / 1000.0,
                result.productsPerSecond(),
                result.totalRowsPerSecond()
        );

        if (properties.exitAfterSeed()) {
            int exitCode = SpringApplication.exit(applicationContext, () -> 0);
            log.info("Exiting after seed completion with code {}", exitCode);
        }
    }
}
