package com.flashcart.catalog;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.catalog.seed.CatalogSeedDataGenerator;
import com.flashcart.catalog.seed.CatalogSeedRunner;
import com.flashcart.catalog.seed.CatalogSeedService;
import com.flashcart.catalog.seed.SeedResult;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.ApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest
@Testcontainers
class CatalogSeedIntegrationTest {

    @Container
    @ServiceConnection
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16.16-alpine");

    private final CatalogSeedService seedService;
    private final JdbcTemplate jdbcTemplate;
    private final TransactionTemplate transactionTemplate;
    private final ObjectMapper objectMapper;
    private final ApplicationContext applicationContext;

    @Autowired
    CatalogSeedIntegrationTest(
            CatalogSeedService seedService,
            JdbcTemplate jdbcTemplate,
            TransactionTemplate transactionTemplate,
            ObjectMapper objectMapper,
            ApplicationContext applicationContext
    ) {
        this.seedService = seedService;
        this.jdbcTemplate = jdbcTemplate;
        this.transactionTemplate = transactionTemplate;
        this.objectMapper = objectMapper;
        this.applicationContext = applicationContext;
    }

    @BeforeEach
    void cleanTables() {
        jdbcTemplate.execute("TRUNCATE TABLE outbox_event, product, category, idempotency_key RESTART IDENTITY CASCADE");
    }

    @Test
    void seedRunnerIsNotRegisteredWithoutExplicitSeedProfileAndOptIn() {
        assertThat(applicationContext.getBeansOfType(CatalogSeedRunner.class)).isEmpty();
    }

    @Test
    void seeds50Categories10000ProductsAndOutboxAtomicallyPreservingExistingDataAndIdempotentOnRerun() {
        // Pre-insert existing non-seed data to verify preservation
        UUID customCatId = UUID.randomUUID();
        UUID customProdId = UUID.randomUUID();
        jdbcTemplate.update("INSERT INTO category (id, name, parent_id) VALUES (?, ?, NULL)", customCatId, "PreExistingCat");
        jdbcTemplate.update(
                "INSERT INTO product (id, sku, name, description, price_cents, currency, category_id, status, version) "
                        + "VALUES (?, 'CUSTOM-01', 'Custom Product', 'Keep me', 4200, 'USD', ?, 'ACTIVE', 0)",
                customProdId, customCatId
        );

        // First seed run: 50 categories + 10,000 products + 10,000 outbox events
        SeedResult first = seedService.seed(50, 10_000, 500);
        assertThat(first.categoriesInserted()).isEqualTo(50);
        assertThat(first.categoriesSkipped()).isZero();
        assertThat(first.productsInserted()).isEqualTo(10_000);
        assertThat(first.productsSkipped()).isZero();
        assertThat(first.productsConflicted()).isZero();
        assertThat(first.outboxEventsInserted()).isEqualTo(10_000);
        assertThat(first.productsPerSecond()).isGreaterThan(0.0);

        assertThat(countRows("category")).isEqualTo(51);
        assertThat(countRows("product")).isEqualTo(10_001);
        assertThat(countRows("outbox_event")).isEqualTo(10_000);
        assertThat(countRows("idempotency_key")).isZero();

        // Verify outbox rows match ProductCreated contract and unpublished state
        Integer validOutboxCount = jdbcTemplate.queryForObject(
                "SELECT count(*) FROM outbox_event "
                        + "WHERE event_type = 'ProductCreated' AND aggregate_type = 'Product' "
                        + "AND published_at IS NULL AND id::text = payload->>'eventId' "
                        + "AND (payload->'payload'->>'aggregateVersion')::int = 0",
                Integer.class
        );
        assertThat(validOutboxCount).isEqualTo(10_000);

        // Verify pre-existing product untouched
        String customName = jdbcTemplate.queryForObject("SELECT name FROM product WHERE id = ?", String.class, customProdId);
        assertThat(customName).isEqualTo("Custom Product");

        // Second seed run: zero duplicates, zero new outbox events
        SeedResult second = seedService.seed(50, 10_000, 500);
        assertThat(second.categoriesInserted()).isZero();
        assertThat(second.categoriesSkipped()).isEqualTo(50);
        assertThat(second.productsInserted()).isZero();
        assertThat(second.productsSkipped()).isEqualTo(10_000);
        assertThat(second.productsConflicted()).isZero();
        assertThat(second.outboxEventsInserted()).isZero();

        assertThat(countRows("category")).isEqualTo(51);
        assertThat(countRows("product")).isEqualTo(10_001);
        assertThat(countRows("outbox_event")).isEqualTo(10_000);
    }

    @Test
    void detectsConflictingSkuWithoutOverwritingExistingProduct() {
        UUID customCatId = UUID.randomUUID();
        UUID conflictingProdId = UUID.randomUUID();
        jdbcTemplate.update("INSERT INTO category (id, name, parent_id) VALUES (?, ?, NULL)", customCatId, "ManualCat");
        jdbcTemplate.update(
                "INSERT INTO product (id, sku, name, description, price_cents, currency, category_id, status, version) "
                        + "VALUES (?, 'SEED-00001', 'Manual Override', 'Do not touch', 77777, 'USD', ?, 'ACTIVE', 0)",
                conflictingProdId, customCatId
        );

        SeedResult result = seedService.seed(50, 100, 50);

        assertThat(result.productsConflicted()).isEqualTo(1);
        assertThat(result.productsInserted()).isEqualTo(99);
        assertThat(result.outboxEventsInserted()).isEqualTo(99);

        Long preservedPrice = jdbcTemplate.queryForObject(
                "SELECT price_cents FROM product WHERE id = ?", Long.class, conflictingProdId
        );
        assertThat(preservedPrice).isEqualTo(77777L);
        assertThat(countRows("outbox_event")).isEqualTo(99);
    }

    @Test
    void concurrentSeedRunsCreateZeroDuplicatesAndZeroOrphanOutboxEvents() throws Exception {
        CyclicBarrier barrier = new CyclicBarrier(2);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<SeedResult> f1 = pool.submit(() -> {
                barrier.await(10, TimeUnit.SECONDS);
                return seedService.seed(50, 500, 100);
            });
            Future<SeedResult> f2 = pool.submit(() -> {
                barrier.await(10, TimeUnit.SECONDS);
                return seedService.seed(50, 500, 100);
            });

            SeedResult r1 = f1.get(30, TimeUnit.SECONDS);
            SeedResult r2 = f2.get(30, TimeUnit.SECONDS);

            assertThat(r1.productsInserted() + r2.productsInserted()).isEqualTo(500);
            assertThat(r1.outboxEventsInserted() + r2.outboxEventsInserted()).isEqualTo(500);
            assertThat(countRows("category")).isEqualTo(50);
            assertThat(countRows("product")).isEqualTo(500);
            assertThat(countRows("outbox_event")).isEqualTo(500);
        } finally {
            pool.shutdown();
            if (!pool.awaitTermination(10, TimeUnit.SECONDS)) {
                pool.shutdownNow();
            }
        }
    }

    @Test
    void failedOutboxSerializationRollsBackProductBatchAtomically() {
        CatalogSeedDataGenerator failingGenerator = new CatalogSeedDataGenerator(objectMapper) {
            @Override
            public String serializeProductCreatedEvent(SeedProduct product) {
                throw new IllegalStateException("Simulated outbox serialization failure");
            }
        };
        CatalogSeedService failingService = new CatalogSeedService(jdbcTemplate, transactionTemplate, failingGenerator);

        assertThatThrownBy(() -> failingService.seed(5, 10, 10))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Simulated outbox serialization failure");

        // Product batch rolled back together with outbox batch (0 products, 0 outbox rows)
        assertThat(countRows("product")).isZero();
        assertThat(countRows("outbox_event")).isZero();
    }

    private int countRows(String table) {
        Integer count = jdbcTemplate.queryForObject("SELECT count(*) FROM " + table, Integer.class);
        return count != null ? count : 0;
    }
}
