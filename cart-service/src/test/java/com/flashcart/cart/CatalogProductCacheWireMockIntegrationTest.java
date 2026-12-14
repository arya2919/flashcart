package com.flashcart.cart;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.cart.api.controller.CartController;
import com.flashcart.cart.api.dto.AddCartItemRequest;
import com.flashcart.cart.catalog.CatalogProductCache;
import com.flashcart.cart.metrics.CartMetrics;
import com.flashcart.cart.repository.RedisCartRepository;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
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

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureObservability
@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class CatalogProductCacheWireMockIntegrationTest {

    @Container
    static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:7.4.2-alpine"))
            .withExposedPorts(6379)
            .withCommand("redis-server", "--save", "", "--appendonly", "no");

    static final WireMockServer WIREMOCK = new WireMockServer(WireMockConfiguration.wireMockConfig().dynamicPort());

    @BeforeAll
    static void startWireMock() {
        WIREMOCK.start();
    }

    @AfterAll
    static void stopWireMock() {
        WIREMOCK.stop();
    }

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        if (!WIREMOCK.isRunning()) {
            WIREMOCK.start();
        }
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
        registry.add("flashcart.cart.catalog.base-url", () -> "http://127.0.0.1:" + WIREMOCK.port());
        registry.add("flashcart.cart.product-cache-ttl-seconds", () -> "60");
        registry.add("flashcart.cart.product-cache-negative-ttl-seconds", () -> "2");
        registry.add("flashcart.cart.product-cache-jitter-seconds", () -> "0");
    }

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private MeterRegistry meterRegistry;

    @BeforeEach
    void resetAll() {
        WIREMOCK.resetAll();
        redisTemplate.getConnectionFactory().getConnection().serverCommands().flushDb();
    }

    @Test
    void coldMissPopulatesCacheAndSubsequentReadHitsWithoutCallingCatalog() throws Exception {
        String userId = "wm-hit-miss";
        UUID productId = UUID.randomUUID();
        stubActiveProduct(productId, "WM-1", "WireMock Keyboard", 15999L, 0);

        // Seed cart hash directly so GET /cart exercises a true cold cache miss
        redisTemplate.opsForHash().put(RedisCartRepository.cartKey(userId), productId.toString(), "2");

        double missBefore = cacheCounter("miss");
        double hitBefore = cacheCounter("hit");

        // 1. Cold miss -> calls WireMock once
        ResponseEntity<String> first = getCart(userId);
        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(objectMapper.readTree(first.getBody()).path("subtotalsByCurrency").path("USD").asLong())
                .isEqualTo(31998L);
        WIREMOCK.verify(1, getRequestedFor(urlEqualTo("/products/" + productId)));
        assertThat(cacheCounter("miss")).isEqualTo(missBefore + 1.0);
        assertThat(redisTemplate.getExpire(CatalogProductCache.cacheKey(productId), TimeUnit.SECONDS))
                .isGreaterThan(50L).isLessThanOrEqualTo(60L);

        // 2. Subsequent hit -> 0 additional WireMock calls
        ResponseEntity<String> second = getCart(userId);
        assertThat(second.getStatusCode()).isEqualTo(HttpStatus.OK);
        WIREMOCK.verify(1, getRequestedFor(urlEqualTo("/products/" + productId)));
        assertThat(cacheCounter("hit")).isEqualTo(hitBefore + 1.0);
    }

    @Test
    void negativeCacheExpiresAndDoesNotBypassAuthoritativeMutationValidation() throws Exception {
        String userId = "wm-negative";
        UUID productId = UUID.randomUUID();
        WIREMOCK.stubFor(get(urlEqualTo("/products/" + productId)).willReturn(aResponse().withStatus(404)));

        redisTemplate.opsForHash().put(RedisCartRepository.cartKey(userId), productId.toString(), "1");

        double notFoundBefore = cacheCounter("not_found");
        double negHitBefore = cacheCounter("negative_hit");

        // 1. First GET /cart -> 404 from WireMock, writes negative sentinel with 2s TTL
        ResponseEntity<String> r1 = getCart(userId);
        assertThat(r1.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(objectMapper.readTree(r1.getBody()).path("items").get(0).path("available").asBoolean()).isFalse();
        WIREMOCK.verify(1, getRequestedFor(urlEqualTo("/products/" + productId)));
        assertThat(cacheCounter("not_found")).isEqualTo(notFoundBefore + 1.0);
        assertThat(redisTemplate.opsForValue().get(CatalogProductCache.cacheKey(productId)))
                .isEqualTo(CatalogProductCache.NEGATIVE_SENTINEL);

        // 2. Immediate second GET /cart -> served from negative cache (0 additional WireMock calls)
        ResponseEntity<String> r2 = getCart(userId);
        assertThat(r2.getStatusCode()).isEqualTo(HttpStatus.OK);
        WIREMOCK.verify(1, getRequestedFor(urlEqualTo("/products/" + productId)));
        assertThat(cacheCounter("negative_hit")).isEqualTo(negHitBefore + 1.0);

        // 3. Authoritative mutation (POST /cart/items) bypasses negative sentinel when product becomes ACTIVE!
        stubActiveProduct(productId, "WM-REVIVED", "Newly Activated Product", 4500L, 0);
        ResponseEntity<String> mutationResp = postItem(userId, "idem-revived-1", productId, 1);
        assertThat(mutationResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        JsonNode body = objectMapper.readTree(mutationResp.getBody());
        assertThat(body.path("items").get(0).path("available").asBoolean()).isTrue();
        assertThat(body.path("items").get(0).path("quantity").asInt()).isEqualTo(2);
        // Sentinel replaced by positive JSON snapshot in Redis
        assertThat(redisTemplate.opsForValue().get(CatalogProductCache.cacheKey(productId)))
                .contains("\"sku\":\"WM-REVIVED\"");
        WIREMOCK.verify(2, getRequestedFor(urlEqualTo("/products/" + productId)));

        // 4. Verify negative-cache TTL expiry on a separate 404 product (2s TTL)
        UUID expiringId = UUID.randomUUID();
        WIREMOCK.stubFor(get(urlEqualTo("/products/" + expiringId)).willReturn(aResponse().withStatus(404)));
        redisTemplate.opsForHash().put(RedisCartRepository.cartKey("wm-expiry"), expiringId.toString(), "1");

        assertThat(getCart("wm-expiry").getStatusCode()).isEqualTo(HttpStatus.OK);
        WIREMOCK.verify(1, getRequestedFor(urlEqualTo("/products/" + expiringId)));
        assertThat(getCart("wm-expiry").getStatusCode()).isEqualTo(HttpStatus.OK);
        WIREMOCK.verify(1, getRequestedFor(urlEqualTo("/products/" + expiringId)));

        // Wait for 2s negative TTL to expire
        Thread.sleep(2300L);
        assertThat(getCart("wm-expiry").getStatusCode()).isEqualTo(HttpStatus.OK);
        WIREMOCK.verify(2, getRequestedFor(urlEqualTo("/products/" + expiringId)));
    }

    @Test
    void infrastructureFailureIsNeverNegativeCachedAndRecoversImmediately() throws Exception {
        String userId = "wm-error";
        UUID productId = UUID.randomUUID();
        WIREMOCK.stubFor(get(urlEqualTo("/products/" + productId))
                .willReturn(aResponse().withStatus(500).withBody("Internal error")));

        redisTemplate.opsForHash().put(RedisCartRepository.cartKey(userId), productId.toString(), "1");
        double errorBefore = cacheCounter("error");

        ResponseEntity<String> failed = getCart(userId);
        assertThat(failed.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(cacheCounter("error")).isEqualTo(errorBefore + 1.0);
        // Must NEVER store a negative sentinel on 500
        assertThat(redisTemplate.hasKey(CatalogProductCache.cacheKey(productId))).isFalse();

        // Next call recovers immediately once catalog-service is healthy
        stubActiveProduct(productId, "WM-RECOVER", "Recovered Item", 3000L, 0);
        ResponseEntity<String> recovered = getCart(userId);
        assertThat(recovered.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(objectMapper.readTree(recovered.getBody()).path("items").get(0).path("sku").asText())
                .isEqualTo("WM-RECOVER");
    }

    @Test
    void coalescesConcurrentMissesForBothExistingAndMissingProductsIntoSingleCatalogCall() throws Exception {
        // 1. 10 concurrent cold misses for an existing product -> exact 1 WireMock call
        UUID existingId = UUID.randomUUID();
        stubActiveProduct(existingId, "WM-SF-1", "Hot SKU", 9999L, 120);
        String userA = "wm-sf-existing";
        redisTemplate.opsForHash().put(RedisCartRepository.cartKey(userA), existingId.toString(), "1");

        runConcurrentGets(userA, 10);
        WIREMOCK.verify(1, getRequestedFor(urlEqualTo("/products/" + existingId)));

        // 2. 10 concurrent cold misses for a missing (404) product -> exact 1 WireMock call
        UUID missingId = UUID.randomUUID();
        WIREMOCK.stubFor(get(urlEqualTo("/products/" + missingId))
                .willReturn(aResponse().withStatus(404).withFixedDelay(120)));
        String userB = "wm-sf-missing";
        redisTemplate.opsForHash().put(RedisCartRepository.cartKey(userB), missingId.toString(), "1");

        runConcurrentGets(userB, 10);
        WIREMOCK.verify(1, getRequestedFor(urlEqualTo("/products/" + missingId)));
        assertThat(redisTemplate.opsForValue().get(CatalogProductCache.cacheKey(missingId)))
                .isEqualTo(CatalogProductCache.NEGATIVE_SENTINEL);
    }

    private void runConcurrentGets(String userId, int concurrency) throws Exception {
        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        CountDownLatch ready = new CountDownLatch(concurrency);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<ResponseEntity<String>>> futures = new ArrayList<>(concurrency);
        for (int i = 0; i < concurrency; i++) {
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
    }

    private void stubActiveProduct(UUID id, String sku, String name, long priceCents, int delayMs) {
        String body = """
                {
                  "id": "%s",
                  "sku": "%s",
                  "name": "%s",
                  "description": "WireMock stubbed product",
                  "priceCents": %d,
                  "currency": "USD",
                  "categoryId": "%s",
                  "status": "ACTIVE",
                  "version": 0,
                  "createdAt": "2026-12-11T00:00:00Z",
                  "updatedAt": "2026-12-11T00:00:00Z"
                }
                """.formatted(id, sku, name, priceCents, UUID.randomUUID());
        var responseBuilder = aResponse()
                .withStatus(200)
                .withHeader("Content-Type", "application/json")
                .withBody(body);
        if (delayMs > 0) {
            responseBuilder.withFixedDelay(delayMs);
        }
        WIREMOCK.stubFor(get(urlEqualTo("/products/" + id)).willReturn(responseBuilder));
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
        headers.set(CartController.IDEMPOTENCY_KEY_HEADER, idemKey);
        return restTemplate.exchange(
                "/cart/items",
                HttpMethod.POST,
                new HttpEntity<>(new AddCartItemRequest(productId, qty), headers),
                String.class
        );
    }

    private double cacheCounter(String outcome) {
        var counter = meterRegistry.find(CartMetrics.METRIC_CATALOG_CACHE_REQUESTS)
                .tag("outcome", outcome)
                .counter();
        return counter != null ? counter.count() : 0.0;
    }
}
