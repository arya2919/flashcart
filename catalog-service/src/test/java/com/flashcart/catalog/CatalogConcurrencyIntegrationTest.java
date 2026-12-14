package com.flashcart.catalog;

import com.fasterxml.jackson.databind.JsonNode;
import com.flashcart.catalog.api.dto.CategoryResponse;
import com.flashcart.catalog.api.dto.CreateCategoryRequest;
import com.flashcart.catalog.api.dto.CreateProductRequest;
import com.flashcart.catalog.api.dto.ProductResponse;
import com.flashcart.catalog.api.dto.UpdateProductRequest;
import com.flashcart.catalog.repository.IdempotencyKeyRepository;
import com.flashcart.catalog.repository.ProductRepository;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.boot.web.client.RestTemplateCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.sql.Timestamp;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(CatalogConcurrencyIntegrationTest.ConcurrencyHooksConfig.class)
@Testcontainers
class CatalogConcurrencyIntegrationTest {

    private static final long TIMEOUT_SECONDS = 10L;

    @Container
    @ServiceConnection
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16.16-alpine");

    private final TestRestTemplate restTemplate;
    private final JdbcTemplate jdbcTemplate;
    private final ConcurrencyHooks hooks;

    @Autowired
    CatalogConcurrencyIntegrationTest(
            TestRestTemplate restTemplate,
            JdbcTemplate jdbcTemplate,
            ConcurrencyHooks hooks
    ) {
        this.restTemplate = restTemplate;
        this.jdbcTemplate = jdbcTemplate;
        this.hooks = hooks;
    }

    @BeforeEach
    void cleanDatabaseAndResetHooks() {
        hooks.reset();
        jdbcTemplate.execute("TRUNCATE TABLE outbox_event, product, category, idempotency_key RESTART IDENTITY CASCADE");
    }

    @AfterEach
    void resetHooks() {
        hooks.reset();
    }

    @RepeatedTest(3)
    void concurrentPostSameKeyAndPayloadReplaysSingleCreatedProduct() throws Exception {
        UUID categoryId = createCategory("cat-same-key", "Keyboards");
        String sharedKey = "post-same-key";
        CreateProductRequest request = new CreateProductRequest(
                "CONC-SAME-1", "Split Keyboard", "Ergonomic", 18900L, "USD", categoryId
        );

        CountDownLatch tx1HoldingKeyLock = new CountDownLatch(1);
        CountDownLatch tx2EnteringTryClaim = new CountDownLatch(1);
        AtomicInteger claimCount = new AtomicInteger(0);

        // Guarantee Tx2 enters tryClaim while Tx1 still holds the uncommitted PK lock on (key, operation)
        hooks.beforeTryClaim = key -> {
            if (sharedKey.equals(key) && claimCount.incrementAndGet() == 2) {
                tx2EnteringTryClaim.countDown();
            }
        };
        hooks.afterProductSaveAndFlush = () -> {
            tx1HoldingKeyLock.countDown();
            awaitLatch(tx2EnteringTryClaim);
        };

        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<ResponseEntity<ProductResponse>> f1 = pool.submit(() ->
                    postJson("/products", sharedKey, request, ProductResponse.class)
            );
            Future<ResponseEntity<ProductResponse>> f2 = pool.submit(() -> {
                awaitLatch(tx1HoldingKeyLock);
                return postJson("/products", sharedKey, request, ProductResponse.class);
            });

            ResponseEntity<ProductResponse> r1 = f1.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            ResponseEntity<ProductResponse> r2 = f2.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            assertThat(r1.getStatusCode()).isEqualTo(HttpStatus.CREATED);
            assertThat(r2.getStatusCode()).isEqualTo(HttpStatus.CREATED);
            assertThat(r1.getBody()).isNotNull();
            assertThat(r2.getBody()).isEqualTo(r1.getBody());
            assertThat(r1.getHeaders().getLocation()).isEqualTo(URI.create("/products/" + r1.getBody().id()));
            assertThat(r2.getHeaders().getLocation()).isEqualTo(r1.getHeaders().getLocation());
        } finally {
            shutdownPool(pool);
        }

        assertThat(countRows("product")).isEqualTo(1);
        assertThat(countIdempotencyRowsByStatus("CREATE_PRODUCT", "COMPLETED")).isEqualTo(1);
        assertThat(countIdempotencyRowsByStatus("CREATE_PRODUCT", "IN_PROGRESS")).isZero();
    }

    @RepeatedTest(3)
    void concurrentPostSameSkuDifferentKeysYieldsOne201One409AndNoStrandedKey() throws Exception {
        UUID categoryId = createCategory("cat-same-sku", "Mice");
        CreateProductRequest req1 = new CreateProductRequest("RACE-SKU-1", "Mouse A", "", 4900L, "USD", categoryId);
        CreateProductRequest req2 = new CreateProductRequest("RACE-SKU-1", "Mouse B", "", 5900L, "USD", categoryId);

        CyclicBarrier beforeSaveBarrier = new CyclicBarrier(2);
        hooks.beforeProductSaveAndFlush = () -> awaitBarrier(beforeSaveBarrier);

        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<ResponseEntity<JsonNode>> f1 = pool.submit(() ->
                    postJson("/products", "sku-race-key-1", req1, JsonNode.class)
            );
            Future<ResponseEntity<JsonNode>> f2 = pool.submit(() ->
                    postJson("/products", "sku-race-key-2", req2, JsonNode.class)
            );

            List<ResponseEntity<JsonNode>> responses = List.of(
                    f1.get(TIMEOUT_SECONDS, TimeUnit.SECONDS),
                    f2.get(TIMEOUT_SECONDS, TimeUnit.SECONDS)
            );

            List<ResponseEntity<JsonNode>> created = responses.stream()
                    .filter(r -> r.getStatusCode().equals(HttpStatus.CREATED))
                    .toList();
            List<ResponseEntity<JsonNode>> conflicts = responses.stream()
                    .filter(r -> r.getStatusCode().equals(HttpStatus.CONFLICT))
                    .toList();

            assertThat(created).hasSize(1);
            assertThat(conflicts).hasSize(1);
            assertThat(conflicts.getFirst().getBody().get("errorCode").asText()).isEqualTo("DUPLICATE_SKU");
        } finally {
            shutdownPool(pool);
        }

        assertThat(countRows("product")).isEqualTo(1);
        assertThat(countIdempotencyRowsByStatus("CREATE_PRODUCT", "COMPLETED")).isEqualTo(1);
        assertThat(countIdempotencyRowsByStatus("CREATE_PRODUCT", "IN_PROGRESS")).isZero();
    }

    @RepeatedTest(3)
    void concurrentPutSameVersionDifferentKeysYieldsOne200One409AndSingleVersionIncrement() throws Exception {
        UUID categoryId = createCategory("cat-put-race", "Monitors");
        ProductResponse initial = createProduct("seed-put", "MON-RACE-1", "Monitor", 30000L, categoryId);

        UpdateProductRequest updA = new UpdateProductRequest("MON-RACE-1", "Monitor A", "", 31000L, "USD", categoryId, 0L);
        UpdateProductRequest updB = new UpdateProductRequest("MON-RACE-1", "Monitor B", "", 32000L, "USD", categoryId, 0L);

        // Both transactions load version 0 concurrently before either executes UPDATE ... WHERE version = 0
        CyclicBarrier afterLoadBarrier = new CyclicBarrier(2);
        hooks.afterProductFindById = id -> {
            if (initial.id().equals(id)) {
                awaitBarrier(afterLoadBarrier);
            }
        };

        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<ResponseEntity<JsonNode>> f1 = pool.submit(() ->
                    putJson("/products/" + initial.id(), "put-race-key-1", updA, JsonNode.class)
            );
            Future<ResponseEntity<JsonNode>> f2 = pool.submit(() ->
                    putJson("/products/" + initial.id(), "put-race-key-2", updB, JsonNode.class)
            );

            List<ResponseEntity<JsonNode>> responses = List.of(
                    f1.get(TIMEOUT_SECONDS, TimeUnit.SECONDS),
                    f2.get(TIMEOUT_SECONDS, TimeUnit.SECONDS)
            );

            List<ResponseEntity<JsonNode>> successes = responses.stream()
                    .filter(r -> r.getStatusCode().equals(HttpStatus.OK))
                    .toList();
            List<ResponseEntity<JsonNode>> conflicts = responses.stream()
                    .filter(r -> r.getStatusCode().equals(HttpStatus.CONFLICT))
                    .toList();

            assertThat(successes).hasSize(1);
            assertThat(conflicts).hasSize(1);
            assertThat(successes.getFirst().getBody().get("version").asLong()).isEqualTo(1L);
            assertThat(conflicts.getFirst().getBody().get("errorCode").asText()).isEqualTo("OPTIMISTIC_LOCK_CONFLICT");
        } finally {
            shutdownPool(pool);
        }

        assertThat(queryProductVersion(initial.id())).isEqualTo(1L);
        assertThat(countIdempotencyRowsByStatus("UPDATE_PRODUCT", "COMPLETED")).isEqualTo(1);
        assertThat(countIdempotencyRowsByStatus("UPDATE_PRODUCT", "IN_PROGRESS")).isZero();
    }

    @RepeatedTest(3)
    void concurrentPostSameKeyDifferentPayloadsYieldsOne201AndOne409Conflict() throws Exception {
        UUID categoryId = createCategory("cat-payload-conflict", "Audio");
        String sharedKey = "shared-conflict-key";
        CreateProductRequest req1 = new CreateProductRequest("AUD-RACE-1", "Headphones A", "", 9900L, "USD", categoryId);
        CreateProductRequest req2 = new CreateProductRequest("AUD-RACE-2", "Headphones B", "", 14900L, "USD", categoryId);

        CountDownLatch tx1HoldingKeyLock = new CountDownLatch(1);
        CountDownLatch tx2EnteringTryClaim = new CountDownLatch(1);
        AtomicInteger claimCount = new AtomicInteger(0);

        hooks.beforeTryClaim = key -> {
            if (sharedKey.equals(key) && claimCount.incrementAndGet() == 2) {
                tx2EnteringTryClaim.countDown();
            }
        };
        hooks.afterProductSaveAndFlush = () -> {
            tx1HoldingKeyLock.countDown();
            awaitLatch(tx2EnteringTryClaim);
        };

        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<ResponseEntity<JsonNode>> f1 = pool.submit(() ->
                    postJson("/products", sharedKey, req1, JsonNode.class)
            );
            Future<ResponseEntity<JsonNode>> f2 = pool.submit(() -> {
                awaitLatch(tx1HoldingKeyLock);
                return postJson("/products", sharedKey, req2, JsonNode.class);
            });

            List<ResponseEntity<JsonNode>> responses = List.of(
                    f1.get(TIMEOUT_SECONDS, TimeUnit.SECONDS),
                    f2.get(TIMEOUT_SECONDS, TimeUnit.SECONDS)
            );

            List<ResponseEntity<JsonNode>> created = responses.stream()
                    .filter(r -> r.getStatusCode().equals(HttpStatus.CREATED))
                    .toList();
            List<ResponseEntity<JsonNode>> conflicts = responses.stream()
                    .filter(r -> r.getStatusCode().equals(HttpStatus.CONFLICT))
                    .toList();

            assertThat(created).hasSize(1);
            assertThat(conflicts).hasSize(1);
            assertThat(conflicts.getFirst().getBody().get("errorCode").asText()).isEqualTo("IDEMPOTENCY_CONFLICT");
        } finally {
            shutdownPool(pool);
        }

        assertThat(countRows("product")).isEqualTo(1);
        assertThat(countIdempotencyRowsByStatus("CREATE_PRODUCT", "COMPLETED")).isEqualTo(1);
        assertThat(countIdempotencyRowsByStatus("CREATE_PRODUCT", "IN_PROGRESS")).isZero();
    }

    @RepeatedTest(3)
    void concurrentDeleteRequestsDeactivateOnceWithoutDuplicateStateTransitions() throws Exception {
        UUID categoryId = createCategory("cat-del-race", "Cables");

        // Sub-case A: Same Idempotency-Key -> both return bodyless 204, single version increment
        ProductResponse sameKeyTarget = createProduct("seed-del-a", "CBL-01", "USB-C Cable", 1200L, categoryId);
        CountDownLatch tx1HoldingDeleteLock = new CountDownLatch(1);
        CountDownLatch tx2EnteringDeleteClaim = new CountDownLatch(1);
        AtomicInteger deleteClaimCount = new AtomicInteger(0);

        hooks.beforeTryClaim = key -> {
            if ("del-same-key".equals(key) && deleteClaimCount.incrementAndGet() == 2) {
                tx2EnteringDeleteClaim.countDown();
            }
        };
        hooks.afterProductSaveAndFlush = () -> {
            tx1HoldingDeleteLock.countDown();
            awaitLatch(tx2EnteringDeleteClaim);
        };

        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<ResponseEntity<String>> f1 = pool.submit(() ->
                    deleteWithKey("/products/" + sameKeyTarget.id(), "del-same-key", String.class)
            );
            Future<ResponseEntity<String>> f2 = pool.submit(() -> {
                awaitLatch(tx1HoldingDeleteLock);
                return deleteWithKey("/products/" + sameKeyTarget.id(), "del-same-key", String.class);
            });

            ResponseEntity<String> r1 = f1.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            ResponseEntity<String> r2 = f2.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertThat(r1.getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);
            assertThat(r2.getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);
            assertThat(r1.getBody()).isNull();
            assertThat(r2.getBody()).isNull();
        } finally {
            shutdownPool(pool);
        }

        assertThat(queryProductStatus(sameKeyTarget.id())).isEqualTo("INACTIVE");
        assertThat(queryProductVersion(sameKeyTarget.id())).isEqualTo(1L);
        Timestamp sameKeyUpdatedAt = queryProductUpdatedAt(sameKeyTarget.id());
        assertThat(sameKeyUpdatedAt).isNotNull();

        // Sub-case B: Different Idempotency-Keys overlapping at findById -> single state transition (version == 1)
        hooks.reset();
        ProductResponse diffKeyTarget = createProduct("seed-del-b", "CBL-02", "HDMI Cable", 1500L, categoryId);
        CyclicBarrier afterLoadBarrier = new CyclicBarrier(2);
        hooks.afterProductFindById = id -> {
            if (diffKeyTarget.id().equals(id)) {
                awaitBarrier(afterLoadBarrier);
            }
        };

        ExecutorService poolB = Executors.newFixedThreadPool(2);
        try {
            Future<ResponseEntity<String>> f1 = poolB.submit(() ->
                    deleteWithKey("/products/" + diffKeyTarget.id(), "del-diff-1", String.class)
            );
            Future<ResponseEntity<String>> f2 = poolB.submit(() ->
                    deleteWithKey("/products/" + diffKeyTarget.id(), "del-diff-2", String.class)
            );

            List<ResponseEntity<String>> responses = List.of(
                    f1.get(TIMEOUT_SECONDS, TimeUnit.SECONDS),
                    f2.get(TIMEOUT_SECONDS, TimeUnit.SECONDS)
            );
            long noContentCount = responses.stream().filter(r -> r.getStatusCode().equals(HttpStatus.NO_CONTENT)).count();
            long conflictCount = responses.stream().filter(r -> r.getStatusCode().equals(HttpStatus.CONFLICT)).count();
            assertThat(noContentCount).isEqualTo(1);
            assertThat(conflictCount).isEqualTo(1);
        } finally {
            shutdownPool(poolB);
        }

        assertThat(queryProductStatus(diffKeyTarget.id())).isEqualTo("INACTIVE");
        assertThat(queryProductVersion(diffKeyTarget.id())).isEqualTo(1L);
        assertThat(countIdempotencyRowsByStatus("DELETE_PRODUCT", "IN_PROGRESS")).isZero();
    }

    @Test
    void postFlushPreCommitFailureRollsBackProductAndIdempotencyAtomically() {
        UUID categoryId = createCategory("cat-rollback", "Storage");
        String key = "post-flush-fail-key";
        CreateProductRequest request = new CreateProductRequest(
                "SSD-FAIL-1", "NVMe 1TB", "PCIe Gen4", 8900L, "USD", categoryId
        );

        // Allow productRepository.saveAndFlush to flush the real INSERT, then fail before commit
        hooks.beforeMarkCompleted = k -> {
            if (key.equals(k)) {
                throw new IllegalStateException("Simulated pre-commit failure after product flush");
            }
        };

        ResponseEntity<JsonNode> failedResp = postJson("/products", key, request, JsonNode.class);
        assertThat(failedResp.getStatusCode()).isEqualTo(HttpStatus.INTERNAL_SERVER_ERROR);
        assertThat(failedResp.getBody().get("errorCode").asText()).isEqualTo("INTERNAL_ERROR");

        // Both the flushed product insert and the IN_PROGRESS idempotency key rolled back together
        assertThat(countRows("product")).isZero();
        assertThat(countIdempotencyRows(key, "CREATE_PRODUCT")).isZero();

        // Clearing the injected failure lets a client retry with the exact same key and succeed
        hooks.reset();
        ResponseEntity<ProductResponse> retryResp = postJson("/products", key, request, ProductResponse.class);
        assertThat(retryResp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(retryResp.getBody()).isNotNull();
        assertThat(retryResp.getBody().sku()).isEqualTo("SSD-FAIL-1");
        assertThat(countRows("product")).isEqualTo(1);
        assertThat(countIdempotencyRowsByStatus("CREATE_PRODUCT", "COMPLETED")).isEqualTo(1);
    }

    private UUID createCategory(String key, String name) {
        ResponseEntity<CategoryResponse> resp = postJson(
                "/categories", key, new CreateCategoryRequest(name, null), CategoryResponse.class
        );
        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(resp.getBody()).isNotNull();
        return resp.getBody().id();
    }

    private ProductResponse createProduct(String key, String sku, String name, long priceCents, UUID categoryId) {
        ResponseEntity<ProductResponse> resp = postJson(
                "/products", key, new CreateProductRequest(sku, name, "", priceCents, "USD", categoryId), ProductResponse.class
        );
        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(resp.getBody()).isNotNull();
        return resp.getBody();
    }

    private <T> ResponseEntity<T> postJson(String path, String idempotencyKey, Object body, Class<T> responseType) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("Idempotency-Key", idempotencyKey);
        return restTemplate.exchange(path, HttpMethod.POST, new HttpEntity<>(body, headers), responseType);
    }

    private <T> ResponseEntity<T> putJson(String path, String idempotencyKey, Object body, Class<T> responseType) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("Idempotency-Key", idempotencyKey);
        return restTemplate.exchange(path, HttpMethod.PUT, new HttpEntity<>(body, headers), responseType);
    }

    private <T> ResponseEntity<T> deleteWithKey(String path, String idempotencyKey, Class<T> responseType) {
        HttpHeaders headers = new HttpHeaders();
        headers.set("Idempotency-Key", idempotencyKey);
        return restTemplate.exchange(path, HttpMethod.DELETE, new HttpEntity<>(headers), responseType);
    }

    private void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Timed out waiting for synchronization latch");
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted waiting for synchronization latch", ex);
        }
    }

    private void awaitBarrier(CyclicBarrier barrier) {
        try {
            barrier.await(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (Exception ex) {
            throw new IllegalStateException("Failed waiting at synchronization barrier", ex);
        }
    }

    private void shutdownPool(ExecutorService pool) throws InterruptedException {
        pool.shutdown();
        if (!pool.awaitTermination(TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
            pool.shutdownNow();
        }
    }

    private int countRows(String table) {
        Integer count = jdbcTemplate.queryForObject("SELECT count(*) FROM " + table, Integer.class);
        return count != null ? count : 0;
    }

    private int countIdempotencyRows(String key, String operation) {
        Integer count = jdbcTemplate.queryForObject(
                "SELECT count(*) FROM idempotency_key WHERE key = ? AND operation = ?",
                Integer.class,
                key,
                operation
        );
        return count != null ? count : 0;
    }

    private int countIdempotencyRowsByStatus(String operation, String status) {
        Integer count = jdbcTemplate.queryForObject(
                "SELECT count(*) FROM idempotency_key WHERE operation = ? AND status = ?",
                Integer.class,
                operation,
                status
        );
        return count != null ? count : 0;
    }

    private long queryProductVersion(UUID productId) {
        Long version = jdbcTemplate.queryForObject("SELECT version FROM product WHERE id = ?", Long.class, productId);
        return version != null ? version : -1L;
    }

    private String queryProductStatus(UUID productId) {
        return jdbcTemplate.queryForObject("SELECT status FROM product WHERE id = ?", String.class, productId);
    }

    private Timestamp queryProductUpdatedAt(UUID productId) {
        return jdbcTemplate.queryForObject("SELECT updated_at FROM product WHERE id = ?", Timestamp.class, productId);
    }

    static class ConcurrencyHooks {
        volatile Consumer<String> beforeTryClaim;
        volatile Consumer<String> beforeMarkCompleted;
        volatile Runnable beforeProductSaveAndFlush;
        volatile Runnable afterProductSaveAndFlush;
        volatile Consumer<UUID> afterProductFindById;

        void reset() {
            beforeTryClaim = null;
            beforeMarkCompleted = null;
            beforeProductSaveAndFlush = null;
            afterProductSaveAndFlush = null;
            afterProductFindById = null;
        }
    }

    @TestConfiguration
    static class ConcurrencyHooksConfig {

        @Bean
        ConcurrencyHooks concurrencyHooks() {
            return new ConcurrencyHooks();
        }

        @Bean
        RestTemplateCustomizer boundedHttpTimeoutsCustomizer() {
            return restTemplate -> {
                SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
                factory.setConnectTimeout(Duration.ofSeconds(5));
                factory.setReadTimeout(Duration.ofSeconds(TIMEOUT_SECONDS));
                restTemplate.setRequestFactory(factory);
            };
        }

        @Bean
        static BeanPostProcessor repositoryConcurrencyProxyPostProcessor(ConcurrencyHooks hooks) {
            return new BeanPostProcessor() {
                @Override
                public Object postProcessAfterInitialization(Object bean, String beanName) throws BeansException {
                    if (bean instanceof ProductRepository delegate) {
                        return Proxy.newProxyInstance(
                                ProductRepository.class.getClassLoader(),
                                new Class<?>[]{ProductRepository.class},
                                (proxy, method, args) -> {
                                    if ("saveAndFlush".equals(method.getName())) {
                                        Runnable before = hooks.beforeProductSaveAndFlush;
                                        if (before != null) {
                                            before.run();
                                        }
                                    }
                                    Object result = invokeTarget(delegate, method, args);
                                    if ("saveAndFlush".equals(method.getName())) {
                                        Runnable after = hooks.afterProductSaveAndFlush;
                                        if (after != null) {
                                            after.run();
                                        }
                                    } else if ("findById".equals(method.getName()) && args != null && args.length == 1 && args[0] instanceof UUID id) {
                                        Consumer<UUID> afterFind = hooks.afterProductFindById;
                                        if (afterFind != null) {
                                            afterFind.accept(id);
                                        }
                                    }
                                    return result;
                                }
                        );
                    }
                    if (bean instanceof IdempotencyKeyRepository delegate) {
                        return Proxy.newProxyInstance(
                                IdempotencyKeyRepository.class.getClassLoader(),
                                new Class<?>[]{IdempotencyKeyRepository.class},
                                (proxy, method, args) -> {
                                    if ("tryClaim".equals(method.getName()) && args != null && args.length >= 1 && args[0] instanceof String key) {
                                        Consumer<String> beforeClaim = hooks.beforeTryClaim;
                                        if (beforeClaim != null) {
                                            beforeClaim.accept(key);
                                        }
                                    } else if ("markCompleted".equals(method.getName()) && args != null && args.length >= 1 && args[0] instanceof String key) {
                                        Consumer<String> beforeComplete = hooks.beforeMarkCompleted;
                                        if (beforeComplete != null) {
                                            beforeComplete.accept(key);
                                        }
                                    }
                                    return invokeTarget(delegate, method, args);
                                }
                        );
                    }
                    return bean;
                }
            };
        }

        private static Object invokeTarget(Object target, java.lang.reflect.Method method, Object[] args) throws Throwable {
            try {
                return method.invoke(target, args);
            } catch (InvocationTargetException ex) {
                throw ex.getTargetException();
            }
        }
    }
}
