package com.flashcart.cart;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.cart.api.controller.CartController;
import com.flashcart.cart.api.dto.AddCartItemRequest;
import com.flashcart.cart.api.dto.UpdateCartItemRequest;
import com.flashcart.cart.api.error.CartException;
import com.flashcart.cart.catalog.CatalogClient;
import com.flashcart.cart.catalog.CatalogProductCache;
import com.flashcart.cart.catalog.CatalogProductSnapshot;
import com.flashcart.cart.repository.RedisCartRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "spring.main.allow-bean-definition-overriding=true"
)
@AutoConfigureObservability
@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class CartApiIntegrationTest {

    @Container
    static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:7.4.2-alpine"))
            .withExposedPorts(6379)
            .withCommand("redis-server", "--save", "", "--appendonly", "no");

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
        registry.add("flashcart.cart.product-cache-ttl-seconds", () -> "60");
        registry.add("flashcart.cart.product-cache-jitter-seconds", () -> "0");
    }

    @TestConfiguration
    static class StubCatalogConfig {

        @Bean
        @Primary
        StubCatalogClient stubCatalogClient() {
            return new StubCatalogClient();
        }
    }

    static class StubCatalogClient implements CatalogClient {

        private final Map<UUID, CatalogProductSnapshot> products = new ConcurrentHashMap<>();
        private final AtomicBoolean unavailable = new AtomicBoolean(false);
        private final AtomicInteger fetchCalls = new AtomicInteger(0);
        private volatile long artificialDelayMs = 0L;

        void reset() {
            products.clear();
            unavailable.set(false);
            fetchCalls.set(0);
            artificialDelayMs = 0L;
        }

        void putActive(UUID id, String sku, String name, long priceCents, String currency) {
            Instant now = Instant.now();
            products.put(id, new CatalogProductSnapshot(
                    id, sku, name, "Desc", priceCents, currency, UUID.randomUUID(), "ACTIVE", 0L, now, now
            ));
        }

        void remove(UUID id) {
            products.remove(id);
        }

        void setUnavailable(boolean flag) {
            unavailable.set(flag);
        }

        void setArtificialDelayMs(long ms) {
            artificialDelayMs = ms;
        }

        int getFetchCalls() {
            return fetchCalls.get();
        }

        void resetFetchCalls() {
            fetchCalls.set(0);
        }

        @Override
        public Optional<CatalogProductSnapshot> fetchActiveProduct(UUID productId) {
            fetchCalls.incrementAndGet();
            if (artificialDelayMs > 0L) {
                try {
                    Thread.sleep(artificialDelayMs);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                }
            }
            if (unavailable.get()) {
                throw new CartException(
                        HttpStatus.SERVICE_UNAVAILABLE,
                        "CATALOG_UNAVAILABLE",
                        "Simulated catalog outage"
                );
            }
            return Optional.ofNullable(products.get(productId));
        }
    }

    @Autowired
    private StubCatalogClient catalogClient;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    @BeforeEach
    void resetState() {
        catalogClient.reset();
        redisTemplate.getConnectionFactory().getConnection().serverCommands().flushDb();
    }

    @Test
    void crudOperationsUseJsonRedisHashAndRefreshSevenDaySlidingTtlOnWritesOnly() throws Exception {
        String userId = "user-crud-1";
        UUID p1 = UUID.randomUUID();
        UUID p2 = UUID.randomUUID();
        catalogClient.putActive(p1, "SKU-1", "Keyboard", 12999L, "USD");
        catalogClient.putActive(p2, "SKU-2", "Mouse", 4999L, "USD");

        // 1. POST /cart/items
        ResponseEntity<String> add1 = postItem(userId, "idem-1", p1, 2);
        assertThat(add1.getStatusCode()).isEqualTo(HttpStatus.OK);
        JsonNode body1 = objectMapper.readTree(add1.getBody());
        assertThat(body1.path("itemCount").asInt()).isEqualTo(1);
        assertThat(body1.path("totalQuantity").asInt()).isEqualTo(2);
        assertThat(body1.path("subtotalsByCurrency").path("USD").asLong()).isEqualTo(25998L);

        // Verify plain UTF-8 HASH & JSON product cache (zero JDK serialization)
        String cartKey = RedisCartRepository.cartKey(userId);
        assertThat(redisTemplate.opsForHash().get(cartKey, p1.toString())).isEqualTo("2");
        String cachedJson = redisTemplate.opsForValue().get(CatalogProductCache.cacheKey(p1));
        assertThat(cachedJson).contains("\"sku\":\"SKU-1\"").contains("\"priceCents\":12999");

        // Verify 7-day TTL set on write
        Long ttlAfterPost = redisTemplate.getExpire(cartKey, TimeUnit.SECONDS);
        assertThat(ttlAfterPost).isGreaterThan(604700L).isLessThanOrEqualTo(604800L);

        // 2. Shorten TTL and verify GET /cart does NOT extend TTL
        redisTemplate.expire(cartKey, Duration.ofSeconds(120));
        ResponseEntity<String> getResp = getCart(userId);
        assertThat(getResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        Long ttlAfterGet = redisTemplate.getExpire(cartKey, TimeUnit.SECONDS);
        assertThat(ttlAfterGet).isLessThanOrEqualTo(120L);

        // 3. PUT /cart/items/{p2} sets quantity and refreshes 7-day TTL
        ResponseEntity<String> putResp = putItem(userId, p2, 3);
        assertThat(putResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(redisTemplate.getExpire(cartKey, TimeUnit.SECONDS)).isGreaterThan(604700L);
        assertThat(objectMapper.readTree(putResp.getBody()).path("itemCount").asInt()).isEqualTo(2);

        // 4. PUT quantity=0 removes item
        ResponseEntity<String> removeViaPut = putItem(userId, p1, 0);
        assertThat(removeViaPut.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(objectMapper.readTree(removeViaPut.getBody()).path("itemCount").asInt()).isEqualTo(1);

        // 5. DELETE /cart/items/{p2} removes last item -> Redis deletes cart key automatically
        ResponseEntity<String> delItem = deleteItem(userId, p2);
        assertThat(delItem.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(objectMapper.readTree(delItem.getBody()).path("itemCount").asInt()).isZero();
        assertThat(redisTemplate.hasKey(cartKey)).isFalse();

        // 6. DELETE /cart clears cart -> 204 No Content
        postItem(userId, "idem-clear", p1, 1);
        ResponseEntity<Void> clearResp = deleteCart(userId);
        assertThat(clearResp.getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);
        assertThat(redisTemplate.hasKey(cartKey)).isFalse();
    }

    @Test
    void enforces50ItemLimit99QuantityLimitAnd422ForUnknownProducts() throws Exception {
        String userId = "user-limits";

        // Unknown product -> 422 Unprocessable Entity
        UUID unknownId = UUID.randomUUID();
        ResponseEntity<String> unknownPost = postItem(userId, "idem-unknown", unknownId, 1);
        assertThat(unknownPost.getStatusCode()).isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY);
        assertThat(objectMapper.readTree(unknownPost.getBody()).path("errorCode").asText())
                .isEqualTo("PRODUCT_UNAVAILABLE");

        // Add 50 distinct products -> all succeed
        for (int i = 0; i < 50; i++) {
            UUID pid = UUID.randomUUID();
            catalogClient.putActive(pid, "LIM-" + i, "Item " + i, 100L, "USD");
            ResponseEntity<String> resp = putItem(userId, pid, 1);
            assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.OK);
        }

        // 51st distinct product -> 400 CART_LIMIT_EXCEEDED
        UUID extraId = UUID.randomUUID();
        catalogClient.putActive(extraId, "LIM-51", "Item 51", 100L, "USD");
        ResponseEntity<String> overflow = postItem(userId, "idem-51", extraId, 1);
        assertThat(overflow.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(objectMapper.readTree(overflow.getBody()).path("errorCode").asText())
                .isEqualTo("CART_LIMIT_EXCEEDED");
    }

    @Test
    void handles100ConcurrentUniqueIncrementsWithExact99SuccessesAndOneRejection() throws Exception {
        String userId = "user-concurrent-100";
        UUID productId = UUID.randomUUID();
        catalogClient.putActive(productId, "CONC-100", "Flash Sale Item", 2500L, "USD");

        int totalRequests = 100;
        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        CountDownLatch ready = new CountDownLatch(totalRequests);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<ResponseEntity<String>>> futures = new ArrayList<>(totalRequests);

        for (int i = 0; i < totalRequests; i++) {
            String uniqueKey = "unique-inc-" + i;
            futures.add(pool.submit(() -> {
                ready.countDown();
                start.await(10, TimeUnit.SECONDS);
                return postItem(userId, uniqueKey, productId, 1);
            }));
        }

        assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
        start.countDown();

        int okCount = 0;
        int limitRejectedCount = 0;
        for (Future<ResponseEntity<String>> f : futures) {
            ResponseEntity<String> resp = f.get(15, TimeUnit.SECONDS);
            if (resp.getStatusCode() == HttpStatus.OK) {
                okCount++;
            } else if (resp.getStatusCode() == HttpStatus.BAD_REQUEST
                    && resp.getBody() != null
                    && resp.getBody().contains("QUANTITY_LIMIT_EXCEEDED")) {
                limitRejectedCount++;
            }
        }
        pool.shutdownNow();

        assertThat(okCount).isEqualTo(99);
        assertThat(limitRejectedCount).isEqualTo(1);
        assertThat(redisTemplate.opsForHash().get(RedisCartRepository.cartKey(userId), productId.toString()))
                .isEqualTo("99");
    }

    @Test
    void handlesConcurrentIdenticalIdempotencyKeysAndSequentialPayloadConflicts() throws Exception {
        String userId = "user-idem-race";
        UUID productId = UUID.randomUUID();
        catalogClient.putActive(productId, "IDEM-1", "Headphones", 7999L, "USD");

        // 1. 20 concurrent requests with the EXACT SAME Idempotency-Key and qty=2
        int concurrentThreads = 20;
        String sharedKey = "shared-idem-key-1";
        ExecutorService pool = Executors.newFixedThreadPool(concurrentThreads);
        CountDownLatch ready = new CountDownLatch(concurrentThreads);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<ResponseEntity<String>>> futures = new ArrayList<>(concurrentThreads);

        for (int i = 0; i < concurrentThreads; i++) {
            futures.add(pool.submit(() -> {
                ready.countDown();
                start.await(10, TimeUnit.SECONDS);
                return postItem(userId, sharedKey, productId, 2);
            }));
        }
        assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
        start.countDown();

        for (Future<ResponseEntity<String>> f : futures) {
            assertThat(f.get(15, TimeUnit.SECONDS).getStatusCode()).isEqualTo(HttpStatus.OK);
        }
        pool.shutdownNow();

        // Applied ONCE -> final quantity is exactly 2
        assertThat(redisTemplate.opsForHash().get(RedisCartRepository.cartKey(userId), productId.toString()))
                .isEqualTo("2");

        // 2. Same Idempotency-Key with different payload -> 409 IDEMPOTENCY_CONFLICT
        ResponseEntity<String> conflict = postItem(userId, sharedKey, productId, 5);
        assertThat(conflict.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(objectMapper.readTree(conflict.getBody()).path("errorCode").asText())
                .isEqualTo("IDEMPOTENCY_CONFLICT");

        // 3. Replay after product becomes unavailable STILL succeeds (idempotency precedes catalog validation)
        catalogClient.remove(productId);
        redisTemplate.delete(CatalogProductCache.cacheKey(productId));
        ResponseEntity<String> replayAfterDeactivate = postItem(userId, sharedKey, productId, 2);
        assertThat(replayAfterDeactivate.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(objectMapper.readTree(replayAfterDeactivate.getBody()).path("items").get(0).path("available").asBoolean())
                .isFalse();
    }

    @Test
    void verifiesCacheAsideSingleFlightDeactivatedItemsOutageBehaviorAndPrometheusMetrics() throws Exception {
        String userId = "user-cache";
        UUID productId = UUID.randomUUID();
        catalogClient.putActive(productId, "CACHE-1", "Monitor", 29999L, "USD");

        // Add item (populates product cache via 1 catalog call)
        assertThat(postItem(userId, "idem-cache-1", productId, 1).getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(catalogClient.getFetchCalls()).isEqualTo(1);

        // Warm cache: GET /cart succeeds with 0 additional catalog calls EVEN when catalog-service is down!
        catalogClient.setUnavailable(true);
        ResponseEntity<String> warmGet = getCart(userId);
        assertThat(warmGet.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(catalogClient.getFetchCalls()).isEqualTo(1);

        // Evict primary cache while catalog is still down -> serves bounded stale LKG snapshot (200, stale=true)
        redisTemplate.delete(CatalogProductCache.cacheKey(productId));
        ResponseEntity<String> staleGet = getCart(userId);
        assertThat(staleGet.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(objectMapper.readTree(staleGet.getBody()).path("stale").asBoolean()).isTrue();

        // Evict LKG snapshot as well (past max staleness) while catalog is down -> 503 CATALOG_UNAVAILABLE
        redisTemplate.delete(CatalogProductCache.lkgKey(productId));
        ResponseEntity<String> outageGet = getCart(userId);
        assertThat(outageGet.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(objectMapper.readTree(outageGet.getBody()).path("errorCode").asText())
                .isEqualTo("CATALOG_UNAVAILABLE");

        // Recover catalog with slight delay -> 10 concurrent GET /cart calls coalesce into 1 catalog call!
        catalogClient.setUnavailable(false);
        catalogClient.resetFetchCalls();
        catalogClient.setArtificialDelayMs(80L);

        ExecutorService pool = Executors.newFixedThreadPool(10);
        CountDownLatch ready = new CountDownLatch(10);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<ResponseEntity<String>>> futures = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            futures.add(pool.submit(() -> {
                ready.countDown();
                start.await(5, TimeUnit.SECONDS);
                return getCart(userId);
            }));
        }
        assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
        start.countDown();
        for (Future<ResponseEntity<String>> f : futures) {
            assertThat(f.get(10, TimeUnit.SECONDS).getStatusCode()).isEqualTo(HttpStatus.OK);
        }
        pool.shutdownNow();
        assertThat(catalogClient.getFetchCalls()).isEqualTo(1);

        // Verify Actuator Health (Redis UP) and Prometheus cache hit ratio metrics
        ResponseEntity<String> healthResp = restTemplate.getForEntity("/actuator/health", String.class);
        assertThat(healthResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        JsonNode healthJson = objectMapper.readTree(healthResp.getBody());
        assertThat(healthJson.path("status").asText()).isEqualTo("UP");
        assertThat(healthJson.path("components").path("redis").path("status").asText()).isEqualTo("UP");

        ResponseEntity<String> promResp = restTemplate.getForEntity("/actuator/prometheus", String.class);
        assertThat(promResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(promResp.getBody()).contains("cart_catalog_cache_requests_total");
        assertThat(promResp.getBody()).contains("cart_catalog_cache_hit_ratio");
        assertThat(promResp.getBody()).contains("cart_operations_duration_seconds");
    }

    private ResponseEntity<String> getCart(String userId) {
        HttpHeaders headers = new HttpHeaders();
        headers.set(CartController.USER_ID_HEADER, userId);
        return restTemplate.exchange("/cart", HttpMethod.GET, new HttpEntity<>(headers), String.class);
    }

    private ResponseEntity<String> postItem(String userId, String idemKey, UUID productId, int qty) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set(CartController.USER_ID_HEADER, userId);
        if (idemKey != null) {
            headers.set(CartController.IDEMPOTENCY_KEY_HEADER, idemKey);
        }
        return restTemplate.exchange(
                "/cart/items",
                HttpMethod.POST,
                new HttpEntity<>(new AddCartItemRequest(productId, qty), headers),
                String.class
        );
    }

    private ResponseEntity<String> putItem(String userId, UUID productId, int qty) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set(CartController.USER_ID_HEADER, userId);
        return restTemplate.exchange(
                "/cart/items/" + productId,
                HttpMethod.PUT,
                new HttpEntity<>(new UpdateCartItemRequest(qty), headers),
                String.class
        );
    }

    private ResponseEntity<String> deleteItem(String userId, UUID productId) {
        HttpHeaders headers = new HttpHeaders();
        headers.set(CartController.USER_ID_HEADER, userId);
        return restTemplate.exchange(
                "/cart/items/" + productId,
                HttpMethod.DELETE,
                new HttpEntity<>(headers),
                String.class
        );
    }

    private ResponseEntity<Void> deleteCart(String userId) {
        HttpHeaders headers = new HttpHeaders();
        headers.set(CartController.USER_ID_HEADER, userId);
        return restTemplate.exchange("/cart", HttpMethod.DELETE, new HttpEntity<>(headers), Void.class);
    }
}
