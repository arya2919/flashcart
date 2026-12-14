package com.flashcart.cart;

import com.flashcart.cart.api.dto.AddCartItemRequest;
import com.flashcart.cart.api.dto.CartResponse;
import com.flashcart.cart.catalog.CatalogProductCache;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.stubbing.Scenario;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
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
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "flashcart.cart.catalog.connect-timeout-ms=500",
                "flashcart.cart.catalog.read-timeout-ms=400",
                "flashcart.cart.resilience.overall-deadline-ms=3000",
                "flashcart.cart.resilience.retry-max-attempts=3",
                "flashcart.cart.resilience.retry-initial-wait-ms=50",
                "flashcart.cart.resilience.cb-sliding-window-size=6",
                "flashcart.cart.resilience.cb-minimum-number-of-calls=6",
                "flashcart.cart.resilience.cb-failure-rate-threshold=50.0",
                "flashcart.cart.resilience.cb-open-duration-ms=600",
                "flashcart.cart.resilience.cb-half-open-calls=3",
                "flashcart.cart.resilience.bulkhead-max-concurrent-calls=2",
                "flashcart.cart.resilience.lkg-ttl-seconds=900"
        }
)
@AutoConfigureObservability
@Testcontainers
class CartResilienceIntegrationTest {

    @Container
    static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:7.4-alpine"))
            .withExposedPorts(6379);

    private static WireMockServer catalogMock;

    @BeforeAll
    static void startMock() {
        catalogMock = new WireMockServer(wireMockConfig().dynamicPort());
        catalogMock.start();
    }

    @AfterAll
    static void stopMock() {
        if (catalogMock != null) {
            catalogMock.stop();
        }
    }

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
        registry.add("flashcart.cart.catalog.base-url", () -> "http://127.0.0.1:" + catalogMock.port());
    }

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private CircuitBreaker catalogCircuitBreaker;

    @BeforeEach
    void setUp() {
        catalogMock.resetAll();
        catalogCircuitBreaker.reset();
        var keys = redisTemplate.keys("*");
        if (keys != null && !keys.isEmpty()) {
            redisTemplate.delete(keys);
        }
    }

    @Test
    void verifiesRetries404IsolationBreakerTransitionsStaleReadFallbackBulkheadAndMetrics() throws Exception {
        // 1. Transient 503 retries up to 3 total attempts and succeeds on attempt #3
        UUID retryProductId = UUID.randomUUID();
        catalogMock.stubFor(get(urlEqualTo("/products/" + retryProductId))
                .inScenario("retry-recovery")
                .whenScenarioStateIs(Scenario.STARTED)
                .willReturn(aResponse().withStatus(503))
                .willSetStateTo("attempt-2"));
        catalogMock.stubFor(get(urlEqualTo("/products/" + retryProductId))
                .inScenario("retry-recovery")
                .whenScenarioStateIs("attempt-2")
                .willReturn(aResponse().withStatus(503))
                .willSetStateTo("attempt-3"));
        catalogMock.stubFor(get(urlEqualTo("/products/" + retryProductId))
                .inScenario("retry-recovery")
                .whenScenarioStateIs("attempt-3")
                .willReturn(aResponse().withStatus(200)
                        .withHeader("Content-Type", "application/json")
                        .withBody(productJson(retryProductId, "SKU-RETRY", 1500L))));

        ResponseEntity<CartResponse> addResp = addItem("user-res", "idem-1", retryProductId, 2);
        assertThat(addResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(addResp.getBody().stale()).isFalse();
        catalogMock.verify(3, getRequestedFor(urlEqualTo("/products/" + retryProductId)));

        // 2. Business 404 is NOT retried and does NOT open circuit breaker
        UUID missingId = UUID.randomUUID();
        catalogMock.stubFor(get(urlEqualTo("/products/" + missingId))
                .willReturn(aResponse().withStatus(404)));
        ResponseEntity<String> missingResp = addItemRaw("user-res", "idem-missing", missingId, 1);
        assertThat(missingResp.getStatusCode()).isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY);
        catalogMock.verify(1, getRequestedFor(urlEqualTo("/products/" + missingId)));
        assertThat(catalogCircuitBreaker.getState()).isEqualTo(CircuitBreaker.State.CLOSED);

        // 3. Trip circuit breaker via 2 failed mutation calls (each does 3 attempts = 6 transient calls == window 6)
        UUID failId1 = UUID.randomUUID();
        UUID failId2 = UUID.randomUUID();
        catalogMock.stubFor(get(urlEqualTo("/products/" + failId1)).willReturn(aResponse().withStatus(503)));
        catalogMock.stubFor(get(urlEqualTo("/products/" + failId2)).willReturn(aResponse().withFixedDelay(700).withStatus(200)));

        assertThat(addItemRaw("user-res", "idem-f1", failId1, 1).getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(addItemRaw("user-res", "idem-f2", failId2, 1).getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(catalogCircuitBreaker.getState()).isEqualTo(CircuitBreaker.State.OPEN);

        // 4. While OPEN: evict primary 60s cache key (keeping LKG) -> GET /cart serves stale:true LKG fallback!
        redisTemplate.delete(CatalogProductCache.cacheKey(retryProductId));
        HttpHeaders userHeaders = new HttpHeaders();
        userHeaders.set("X-User-Id", "user-res");
        ResponseEntity<CartResponse> staleCart = restTemplate.exchange(
                "/cart", HttpMethod.GET, new HttpEntity<>(userHeaders), CartResponse.class
        );
        assertThat(staleCart.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(staleCart.getBody().stale()).isTrue();
        assertThat(staleCart.getBody().items()).hasSize(1);
        assertThat(staleCart.getBody().items().getFirst().stale()).isTrue();
        assertThat(staleCart.getBody().items().getFirst().unitPriceCents()).isEqualTo(1500L);

        // Authoritative mutation NEVER uses stale fallback -> fails fast 503 while breaker is OPEN
        UUID mutateId = UUID.randomUUID();
        assertThat(addItemRaw("user-res", "idem-open", mutateId, 1).getStatusCode())
                .isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        catalogMock.verify(0, getRequestedFor(urlEqualTo("/products/" + mutateId)));

        // 5. Wait for OPEN duration (600ms) -> 3 half-open probes succeed -> circuit transitions back to CLOSED
        Thread.sleep(700L);
        for (int i = 0; i < 3; i++) {
            UUID probeId = UUID.randomUUID();
            catalogMock.stubFor(get(urlEqualTo("/products/" + probeId))
                    .willReturn(aResponse().withStatus(200)
                            .withHeader("Content-Type", "application/json")
                            .withBody(productJson(probeId, "SKU-PROBE-" + i, 900L))));
            assertThat(addItem("user-probe", "idem-probe-" + i, probeId, 1).getStatusCode())
                    .isEqualTo(HttpStatus.OK);
        }
        assertThat(catalogCircuitBreaker.getState()).isEqualTo(CircuitBreaker.State.CLOSED);

        // 6. Bulkhead saturation (maxConcurrentCalls=2): 4 concurrent slow calls -> >= 1 rejected immediately with 503
        UUID[] slowIds = {UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID()};
        for (int i = 0; i < slowIds.length; i++) {
            catalogMock.stubFor(get(urlEqualTo("/products/" + slowIds[i]))
                    .willReturn(aResponse().withFixedDelay(250).withStatus(200)
                            .withHeader("Content-Type", "application/json")
                            .withBody(productJson(slowIds[i], "SKU-SLOW-" + i, 500L))));
        }
        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        CountDownLatch gate = new CountDownLatch(1);
        List<Future<HttpStatus>> futures = new ArrayList<>();
        for (int i = 0; i < slowIds.length; i++) {
            final int idx = i;
            futures.add(pool.submit(() -> {
                gate.await();
                return HttpStatus.valueOf(addItemRaw("user-bh-" + idx, "idem-bh-" + idx, slowIds[idx], 1)
                        .getStatusCode().value());
            }));
        }
        gate.countDown();
        int rejectedByBulkhead = 0;
        for (Future<HttpStatus> f : futures) {
            if (f.get(5, TimeUnit.SECONDS) == HttpStatus.SERVICE_UNAVAILABLE) {
                rejectedByBulkhead++;
            }
        }
        pool.close();
        assertThat(rejectedByBulkhead).isGreaterThanOrEqualTo(1);

        // 7. Verify Resilience4j and stale_fallback Prometheus metrics
        ResponseEntity<String> prom = restTemplate.getForEntity("/actuator/prometheus", String.class);
        assertThat(prom.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(prom.getBody())
                .contains("resilience4j_circuitbreaker_state")
                .contains("resilience4j_retry_calls_total")
                .contains("resilience4j_bulkhead_available_concurrent_calls")
                .contains("outcome=\"stale_fallback\"");
    }

    private ResponseEntity<CartResponse> addItem(String userId, String idemKey, UUID productId, int qty) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("X-User-Id", userId);
        headers.set("Idempotency-Key", idemKey);
        return restTemplate.exchange(
                "/cart/items", HttpMethod.POST,
                new HttpEntity<>(new AddCartItemRequest(productId, qty), headers),
                CartResponse.class
        );
    }

    private ResponseEntity<String> addItemRaw(String userId, String idemKey, UUID productId, int qty) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("X-User-Id", userId);
        headers.set("Idempotency-Key", idemKey);
        return restTemplate.exchange(
                "/cart/items", HttpMethod.POST,
                new HttpEntity<>(new AddCartItemRequest(productId, qty), headers),
                String.class
        );
    }

    private static String productJson(UUID id, String sku, long priceCents) {
        return """
                {
                  "id": "%s",
                  "sku": "%s",
                  "name": "Resilience Widget",
                  "priceCents": %d,
                  "currency": "USD",
                  "status": "ACTIVE"
                }
                """.formatted(id, sku, priceCents);
    }
}
