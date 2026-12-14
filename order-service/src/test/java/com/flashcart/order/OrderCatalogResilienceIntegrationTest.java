package com.flashcart.order;

import com.flashcart.order.api.dto.CreateOrderItemRequest;
import com.flashcart.order.api.dto.CreateOrderRequest;
import com.flashcart.order.api.dto.OrderResponse;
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
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.List;
import java.util.UUID;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "flashcart.outbox.relay.enabled=false",
                "flashcart.outbox.topic.auto-create=false",
                "spring.kafka.admin.auto-create=false",
                "flashcart.order.saga.enabled=false",
                "flashcart.order.saga.watchdog-enabled=false",
                "flashcart.order.catalog.connect-timeout-ms=500",
                "flashcart.order.catalog.read-timeout-ms=400",
                "flashcart.order.resilience.overall-deadline-ms=3000",
                "flashcart.order.resilience.retry-max-attempts=3",
                "flashcart.order.resilience.retry-initial-wait-ms=50",
                "flashcart.order.resilience.cb-sliding-window-size=6",
                "flashcart.order.resilience.cb-minimum-number-of-calls=6",
                "flashcart.order.resilience.cb-failure-rate-threshold=50.0",
                "flashcart.order.resilience.cb-open-duration-ms=600",
                "flashcart.order.resilience.cb-half-open-calls=3",
                "flashcart.order.resilience.bulkhead-max-concurrent-calls=25"
        }
)
@AutoConfigureObservability
@Testcontainers
class OrderCatalogResilienceIntegrationTest {

    @Container
    @ServiceConnection
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16.16-alpine");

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
        registry.add("flashcart.order.catalog.base-url", () -> "http://127.0.0.1:" + catalogMock.port());
    }

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private CircuitBreaker orderCatalogCircuitBreaker;

    @BeforeEach
    void setUp() {
        catalogMock.resetAll();
        orderCatalogCircuitBreaker.reset();
        jdbcTemplate.execute("DELETE FROM saga_inbox");
        jdbcTemplate.execute("DELETE FROM saga_state");
        jdbcTemplate.execute("DELETE FROM outbox_event");
        jdbcTemplate.execute("DELETE FROM order_idempotency");
        jdbcTemplate.execute("DELETE FROM order_status_history");
        jdbcTemplate.execute("DELETE FROM order_item");
        jdbcTemplate.execute("DELETE FROM orders");
    }

    @Test
    void verifiesRetries404IsolationOpenBreakerFailFastWithoutStaleFallbackAndRecovery() throws Exception {
        // 1. Transient 503 retries up to 3 attempts and succeeds on attempt #3
        UUID retryProductId = UUID.randomUUID();
        catalogMock.stubFor(get(urlEqualTo("/products/" + retryProductId))
                .inScenario("order-retry")
                .whenScenarioStateIs(Scenario.STARTED)
                .willReturn(aResponse().withStatus(503))
                .willSetStateTo("attempt-2"));
        catalogMock.stubFor(get(urlEqualTo("/products/" + retryProductId))
                .inScenario("order-retry")
                .whenScenarioStateIs("attempt-2")
                .willReturn(aResponse().withStatus(503))
                .willSetStateTo("attempt-3"));
        catalogMock.stubFor(get(urlEqualTo("/products/" + retryProductId))
                .inScenario("order-retry")
                .whenScenarioStateIs("attempt-3")
                .willReturn(aResponse().withStatus(200)
                        .withHeader("Content-Type", "application/json")
                        .withBody(productJson(retryProductId, "ORD-RES-1", 3200L))));

        ResponseEntity<OrderResponse> created = createOrder("ord-user-1", "idem-1", retryProductId, 3200L);
        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        catalogMock.verify(3, getRequestedFor(urlEqualTo("/products/" + retryProductId)));

        // 2. Business 404 returns 422 with 1 attempt and does NOT trip circuit breaker
        UUID missingId = UUID.randomUUID();
        catalogMock.stubFor(get(urlEqualTo("/products/" + missingId)).willReturn(aResponse().withStatus(404)));
        assertThat(createOrderRaw("ord-user-1", "idem-404", missingId, 1000L).getStatusCode())
                .isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY);
        catalogMock.verify(1, getRequestedFor(urlEqualTo("/products/" + missingId)));
        assertThat(orderCatalogCircuitBreaker.getState()).isEqualTo(CircuitBreaker.State.CLOSED);

        // 3. Two failed transient calls (2 * 3 = 6 calls == window 6) open the circuit breaker
        UUID failId1 = UUID.randomUUID();
        UUID failId2 = UUID.randomUUID();
        catalogMock.stubFor(get(urlEqualTo("/products/" + failId1)).willReturn(aResponse().withStatus(503)));
        catalogMock.stubFor(get(urlEqualTo("/products/" + failId2)).willReturn(aResponse().withFixedDelay(700).withStatus(200)));

        assertThat(createOrderRaw("ord-user-1", "idem-f1", failId1, 1000L).getStatusCode())
                .isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(createOrderRaw("ord-user-1", "idem-f2", failId2, 1000L).getStatusCode())
                .isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(orderCatalogCircuitBreaker.getState()).isEqualTo(CircuitBreaker.State.OPEN);

        // 4. While OPEN: checkout NEVER uses stale prices -> fails fast with 503 and ZERO HTTP calls
        UUID openId = UUID.randomUUID();
        assertThat(createOrderRaw("ord-user-1", "idem-open", openId, 1000L).getStatusCode())
                .isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        catalogMock.verify(0, getRequestedFor(urlEqualTo("/products/" + openId)));

        // 5. After 600ms open duration, 3 half-open probes succeed -> circuit closes
        Thread.sleep(700L);
        for (int i = 0; i < 3; i++) {
            UUID probeId = UUID.randomUUID();
            catalogMock.stubFor(get(urlEqualTo("/products/" + probeId))
                    .willReturn(aResponse().withStatus(200)
                            .withHeader("Content-Type", "application/json")
                            .withBody(productJson(probeId, "ORD-PROBE-" + i, 1200L))));
            assertThat(createOrder("ord-user-probe", "idem-probe-" + i, probeId, 1200L).getStatusCode())
                    .isEqualTo(HttpStatus.ACCEPTED);
        }
        assertThat(orderCatalogCircuitBreaker.getState()).isEqualTo(CircuitBreaker.State.CLOSED);

        // 6. Verify Resilience4j Prometheus metrics exposed
        ResponseEntity<String> prom = restTemplate.getForEntity("/actuator/prometheus", String.class);
        assertThat(prom.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(prom.getBody())
                .contains("resilience4j_circuitbreaker_state")
                .contains("resilience4j_retry_calls_total")
                .contains("resilience4j_bulkhead_available_concurrent_calls");
    }

    private ResponseEntity<OrderResponse> createOrder(String userId, String idemKey, UUID productId, long priceCents) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("X-User-Id", userId);
        headers.set("Idempotency-Key", idemKey);
        return restTemplate.exchange(
                "/orders", HttpMethod.POST,
                new HttpEntity<>(new CreateOrderRequest("USD", List.of(new CreateOrderItemRequest(productId, 1, priceCents))), headers),
                OrderResponse.class
        );
    }

    private ResponseEntity<String> createOrderRaw(String userId, String idemKey, UUID productId, long priceCents) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("X-User-Id", userId);
        headers.set("Idempotency-Key", idemKey);
        return restTemplate.exchange(
                "/orders", HttpMethod.POST,
                new HttpEntity<>(new CreateOrderRequest("USD", List.of(new CreateOrderItemRequest(productId, 1, priceCents))), headers),
                String.class
        );
    }

    private static String productJson(UUID id, String sku, long priceCents) {
        return """
                {
                  "id": "%s",
                  "sku": "%s",
                  "name": "Order Resilience Item",
                  "description": "Test",
                  "priceCents": %d,
                  "currency": "USD",
                  "categoryId": "%s",
                  "status": "ACTIVE",
                  "version": 0,
                  "createdAt": "2026-01-01T00:00:00Z",
                  "updatedAt": "2026-01-01T00:00:00Z"
                }
                """.formatted(id, sku, priceCents, UUID.randomUUID());
    }
}
