package com.flashcart.catalog.repository;

import com.flashcart.catalog.domain.CategoryEntity;
import com.flashcart.catalog.domain.IdempotencyKeyEntity;
import com.flashcart.catalog.domain.IdempotencyKeyId;
import com.flashcart.catalog.domain.ProductEntity;
import com.flashcart.catalog.domain.ProductStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DataJpaTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Transactional(propagation = Propagation.NOT_SUPPORTED)
@Testcontainers
class CatalogRepositoryTest {

    @Container
    @ServiceConnection
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16.16-alpine");

    private final IdempotencyKeyRepository idempotencyKeyRepository;
    private final CategoryRepository categoryRepository;
    private final ProductRepository productRepository;
    private final TransactionTemplate transactionTemplate;
    private final JdbcTemplate jdbcTemplate;

    @Autowired
    CatalogRepositoryTest(
            IdempotencyKeyRepository idempotencyKeyRepository,
            CategoryRepository categoryRepository,
            ProductRepository productRepository,
            TransactionTemplate transactionTemplate,
            JdbcTemplate jdbcTemplate
    ) {
        this.idempotencyKeyRepository = idempotencyKeyRepository;
        this.categoryRepository = categoryRepository;
        this.productRepository = productRepository;
        this.transactionTemplate = transactionTemplate;
        this.jdbcTemplate = jdbcTemplate;
    }

    @BeforeEach
    void cleanTables() {
        jdbcTemplate.execute("TRUNCATE TABLE outbox_event, product, category, idempotency_key RESTART IDENTITY CASCADE");
    }

    @Test
    void tryClaimEnforcesCompositePrimaryKeyAtomically() {
        String hashA = "a".repeat(64);
        String hashB = "b".repeat(64);

        Integer firstClaim = transactionTemplate.execute(status ->
                idempotencyKeyRepository.tryClaim("idem-1", "CREATE_PRODUCT", hashA)
        );
        Integer duplicateClaim = transactionTemplate.execute(status ->
                idempotencyKeyRepository.tryClaim("idem-1", "CREATE_PRODUCT", hashA)
        );
        Integer differentOperationClaim = transactionTemplate.execute(status ->
                idempotencyKeyRepository.tryClaim("idem-1", "CREATE_CATEGORY", hashB)
        );

        assertThat(firstClaim).isEqualTo(1);
        assertThat(duplicateClaim).isEqualTo(0);
        assertThat(differentOperationClaim).isEqualTo(1);

        Optional<IdempotencyKeyEntity> productKey = idempotencyKeyRepository.findById(
                new IdempotencyKeyId("idem-1", "CREATE_PRODUCT")
        );
        Optional<IdempotencyKeyEntity> categoryKey = idempotencyKeyRepository.findById(
                new IdempotencyKeyId("idem-1", "CREATE_CATEGORY")
        );

        assertThat(productKey).isPresent();
        assertThat(productKey.get().getRequestHash()).isEqualTo(hashA);
        assertThat(productKey.get().getStatus()).isEqualTo("IN_PROGRESS");

        assertThat(categoryKey).isPresent();
        assertThat(categoryKey.get().getRequestHash()).isEqualTo(hashB);
        assertThat(categoryKey.get().getStatus()).isEqualTo("IN_PROGRESS");
    }

    @Test
    void markCompletedPersistsJsonbResponseBodyAndHandlesNullBodyFor204() {
        String hash = "c".repeat(64);
        String jsonBody = "{\"id\":\"11111111-1111-1111-1111-111111111111\",\"sku\":\"SKU-JSONB\"}";

        transactionTemplate.executeWithoutResult(status -> {
            assertThat(idempotencyKeyRepository.tryClaim("idem-json", "CREATE_PRODUCT", hash)).isEqualTo(1);
            int updated = idempotencyKeyRepository.markCompleted(
                    "idem-json", "CREATE_PRODUCT", 201, "/products/11111111-1111-1111-1111-111111111111", jsonBody
            );
            assertThat(updated).isEqualTo(1);
        });

        IdempotencyKeyEntity stored = idempotencyKeyRepository
                .findById(new IdempotencyKeyId("idem-json", "CREATE_PRODUCT"))
                .orElseThrow();

        assertThat(stored.getStatus()).isEqualTo("COMPLETED");
        assertThat(stored.getResponseStatus()).isEqualTo(201);
        assertThat(stored.getResponseLocation()).isEqualTo("/products/11111111-1111-1111-1111-111111111111");
        assertThat(stored.getResponseBody()).contains("\"sku\"").contains("SKU-JSONB");

        // Verify PostgreSQL stored response_body as queryable JSONB
        String extractedSku = jdbcTemplate.queryForObject(
                "SELECT response_body->>'sku' FROM idempotency_key WHERE key = ? AND operation = ?",
                String.class,
                "idem-json",
                "CREATE_PRODUCT"
        );
        assertThat(extractedSku).isEqualTo("SKU-JSONB");

        // Verify bodyless 204 No Content stores NULL cleanly
        transactionTemplate.executeWithoutResult(status -> {
            assertThat(idempotencyKeyRepository.tryClaim("idem-204", "DELETE_PRODUCT", hash)).isEqualTo(1);
            int updated = idempotencyKeyRepository.markCompleted("idem-204", "DELETE_PRODUCT", 204, null, null);
            assertThat(updated).isEqualTo(1);
        });

        IdempotencyKeyEntity deleted = idempotencyKeyRepository
                .findById(new IdempotencyKeyId("idem-204", "DELETE_PRODUCT"))
                .orElseThrow();
        assertThat(deleted.getStatus()).isEqualTo("COMPLETED");
        assertThat(deleted.getResponseStatus()).isEqualTo(204);
        assertThat(deleted.getResponseLocation()).isNull();
        assertThat(deleted.getResponseBody()).isNull();
    }

    @Test
    void failedTransactionRollsBackInProgressClaimLeavingNoStuckKey() {
        String hash = "d".repeat(64);

        assertThatThrownBy(() -> transactionTemplate.executeWithoutResult(status -> {
            int claimed = idempotencyKeyRepository.tryClaim("idem-rollback", "CREATE_PRODUCT", hash);
            assertThat(claimed).isEqualTo(1);
            throw new IllegalStateException("Simulated business failure after claim");
        }))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Simulated business failure");

        assertThat(idempotencyKeyRepository.findById(new IdempotencyKeyId("idem-rollback", "CREATE_PRODUCT")))
                .isEmpty();

        // Subsequent retry with the same key succeeds cleanly
        Integer retryClaim = transactionTemplate.execute(status ->
                idempotencyKeyRepository.tryClaim("idem-rollback", "CREATE_PRODUCT", hash)
        );
        assertThat(retryClaim).isEqualTo(1);
    }

    @Test
    void idempotencyKeyDefaultsTo24HourExpirationAndSupportsExpirationQueries() {
        String hash = "e".repeat(64);

        transactionTemplate.executeWithoutResult(status ->
                assertThat(idempotencyKeyRepository.tryClaim("idem-exp", "CREATE_CATEGORY", hash)).isEqualTo(1)
        );

        IdempotencyKeyEntity entity = idempotencyKeyRepository
                .findById(new IdempotencyKeyId("idem-exp", "CREATE_CATEGORY"))
                .orElseThrow();

        assertThat(entity.getCreatedAt()).isNotNull();
        assertThat(entity.getExpiresAt()).isNotNull();
        assertThat(Duration.between(entity.getCreatedAt(), entity.getExpiresAt()))
                .isEqualTo(Duration.ofHours(24));

        Integer indexCount = jdbcTemplate.queryForObject(
                "SELECT count(*) FROM pg_indexes WHERE schemaname = 'public' AND indexname = 'idx_idempotency_key_expires_at'",
                Integer.class
        );
        assertThat(indexCount).isEqualTo(1);

        // Simulate an expired key and verify expiration timestamp reflection
        jdbcTemplate.update(
                "UPDATE idempotency_key SET expires_at = now() - INTERVAL '1 hour' WHERE key = ? AND operation = ?",
                "idem-exp",
                "CREATE_CATEGORY"
        );
        IdempotencyKeyEntity expired = idempotencyKeyRepository
                .findById(new IdempotencyKeyId("idem-exp", "CREATE_CATEGORY"))
                .orElseThrow();
        assertThat(expired.getExpiresAt()).isBefore(Instant.now());
    }

    @Test
    void categoryAndProductRepositoriesFilterActiveProductsAndSortDeterministically() {
        UUID catA = UUID.randomUUID();
        UUID catB = UUID.randomUUID();
        UUID activeProductA = UUID.randomUUID();
        UUID activeProductB = UUID.randomUUID();
        UUID inactiveProduct = UUID.randomUUID();

        transactionTemplate.executeWithoutResult(status -> {
            categoryRepository.saveAndFlush(new CategoryEntity(catB, "Zebra", null));
            categoryRepository.saveAndFlush(new CategoryEntity(catA, "Alpha", null));

            Instant t1 = Instant.parse("2026-01-10T10:00:00Z");
            Instant t2 = Instant.parse("2026-01-10T11:00:00Z");
            productRepository.saveAndFlush(new ProductEntity(
                    activeProductA, "SKU-A", "Mouse", "", 1500L, "USD", catA, ProductStatus.ACTIVE, t1
            ));
            productRepository.saveAndFlush(new ProductEntity(
                    activeProductB, "SKU-B", "Keyboard", "", 4500L, "USD", catB, ProductStatus.ACTIVE, t2
            ));
            productRepository.saveAndFlush(new ProductEntity(
                    inactiveProduct, "SKU-C", "Old Item", "", 999L, "USD", catA, ProductStatus.INACTIVE, t2
            ));
        });

        List<CategoryEntity> sortedCategories = categoryRepository.findAll(
                Sort.by(Sort.Order.asc("name"), Sort.Order.asc("id"))
        );
        assertThat(sortedCategories).extracting(CategoryEntity::getName).containsExactly("Alpha", "Zebra");

        assertThat(productRepository.findByIdAndStatus(activeProductA, ProductStatus.ACTIVE)).isPresent();
        assertThat(productRepository.findByIdAndStatus(inactiveProduct, ProductStatus.ACTIVE)).isEmpty();

        Page<ProductEntity> allActive = productRepository.findByStatus(
                ProductStatus.ACTIVE,
                PageRequest.of(0, 10, Sort.by(Sort.Order.desc("priceCents"), Sort.Order.desc("id")))
        );
        assertThat(allActive.getTotalElements()).isEqualTo(2);
        assertThat(allActive.getContent()).extracting(ProductEntity::getSku).containsExactly("SKU-B", "SKU-A");

        Page<ProductEntity> catAActive = productRepository.findByStatusAndCategoryId(
                ProductStatus.ACTIVE,
                catA,
                PageRequest.of(0, 10)
        );
        assertThat(catAActive.getTotalElements()).isEqualTo(1);
        assertThat(catAActive.getContent().getFirst().getId()).isEqualTo(activeProductA);
    }
}
