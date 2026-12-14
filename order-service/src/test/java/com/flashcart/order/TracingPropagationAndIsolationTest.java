package com.flashcart.order;

import com.flashcart.order.api.dto.CreateOrderItemRequest;
import com.flashcart.order.api.dto.CreateOrderRequest;
import com.flashcart.order.api.dto.OrderResponse;
import com.github.tomakehurst.wiremock.WireMockServer;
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
import static com.github.tomakehurst.wiremock.client.WireMock.matching;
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
                "management.tracing.enabled=true",
                "management.tracing.sampling.probability=1.0",
                "management.otlp.tracing.endpoint=http://127.0.0.1:1/v1/traces",
                "management.otlp.tracing.timeout=500ms"
        }
)
@AutoConfigureObservability
@Testcontainers
class TracingPropagationAndIsolationTest {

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

    @BeforeEach
    void setUp() {
        catalogMock.resetAll();
        jdbcTemplate.execute("DELETE FROM saga_inbox");
        jdbcTemplate.execute("DELETE FROM saga_state");
        jdbcTemplate.execute("DELETE FROM outbox_event");
        jdbcTemplate.execute("DELETE FROM order_idempotency");
        jdbcTemplate.execute("DELETE FROM order_status_history");
        jdbcTemplate.execute("DELETE FROM order_item");
        jdbcTemplate.execute("DELETE FROM orders");
    }

    @Test
    void propagatesW3cTraceAcrossCatalogHttpAndOutboxEvenWhenOtlpCollectorIsUnreachable() {
        UUID productId = UUID.randomUUID();
        catalogMock.stubFor(get(urlEqualTo("/products/" + productId))
                .willReturn(aResponse()
                        .withStatus(200)
                        .withHeader("Content-Type", "application/json")
                        .withBody("""
                                {
                                  "id": "%s",
                                  "sku": "SKU-TRACE-1",
                                  "name": "Traceable Keyboard",
                                  "priceCents": 8900,
                                  "currency": "USD",
                                  "status": "ACTIVE"
                                }
                                """.formatted(productId))));

        String incomingTraceId = "4bf92f3577b34da6a3ce929d0e0e4736";
        String incomingTraceparent = "00-" + incomingTraceId + "-00f067aa0ba902b7-01";

        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("X-User-Id", "trace-test-user");
        headers.set("Idempotency-Key", "idem-trace-" + UUID.randomUUID());
        headers.set("traceparent", incomingTraceparent);

        CreateOrderRequest request = new CreateOrderRequest(
                "USD",
                List.of(new CreateOrderItemRequest(productId, 1, 8900L))
        );

        // 1. OTLP collector at 127.0.0.1:1 is unreachable, yet POST /orders succeeds cleanly (202)
        ResponseEntity<OrderResponse> response = restTemplate.postForEntity(
                "/orders",
                new HttpEntity<>(request, headers),
                OrderResponse.class
        );
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(response.getBody()).isNotNull();
        UUID orderId = response.getBody().id();

        // 2. Downstream HTTP call to catalog-service carried the same W3C traceId
        catalogMock.verify(getRequestedFor(urlEqualTo("/products/" + productId))
                .withHeader("traceparent", matching("^00-" + incomingTraceId + "-[0-9a-f]{16}-01$")));

        // 3. Durable outbox_event rows persisted W3C traceparent carrying the same traceId
        List<String> outboxTraceparents = jdbcTemplate.queryForList(
                "SELECT traceparent FROM outbox_event WHERE aggregate_id = ?",
                String.class,
                orderId
        );
        assertThat(outboxTraceparents).isNotEmpty();
        assertThat(outboxTraceparents).allSatisfy(tp ->
                assertThat(tp).matches("^00-" + incomingTraceId + "-[0-9a-f]{16}-01$"));
    }
}
