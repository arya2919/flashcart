package com.flashcart.gateway;

import com.github.tomakehurst.wiremock.WireMockServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

import java.net.ServerSocket;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "flashcart.gateway.rate-limit.redis-timeout-ms=200"
        }
)
@AutoConfigureObservability
class RateLimitingRedisOutageIntegrationTest {

    private static WireMockServer orderMock;
    private static WireMockServer catalogMock;
    private static int closedRedisPort;

    @BeforeAll
    static void startMocks() throws Exception {
        orderMock = new WireMockServer(wireMockConfig().dynamicPort());
        catalogMock = new WireMockServer(wireMockConfig().dynamicPort());
        orderMock.start();
        catalogMock.start();
        try (ServerSocket socket = new ServerSocket(0)) {
            closedRedisPort = socket.getLocalPort();
        }
    }

    @AfterAll
    static void stopMocks() {
        if (orderMock != null) {
            orderMock.stop();
        }
        if (catalogMock != null) {
            catalogMock.stop();
        }
    }

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.host", () -> "127.0.0.1");
        registry.add("spring.data.redis.port", () -> closedRedisPort);
        registry.add("flashcart.gateway.services.order-url", () -> "http://127.0.0.1:" + orderMock.port());
        registry.add("flashcart.gateway.services.catalog-url", () -> "http://127.0.0.1:" + catalogMock.port());
    }

    @Autowired
    private WebTestClient webTestClient;

    @BeforeEach
    void setupMocks() {
        orderMock.resetAll();
        catalogMock.resetAll();
        orderMock.stubFor(post(urlEqualTo("/orders"))
                .willReturn(aResponse().withStatus(202).withBody("{\"status\":\"PENDING\"}")));
        catalogMock.stubFor(get(urlEqualTo("/products"))
                .willReturn(aResponse()
                        .withStatus(200)
                        .withHeader("Content-Type", "application/json")
                        .withBody("{\"items\":[]}")));
    }

    @Test
    void failsClosedOnOrderCreationAndFailsOpenOnCatalogReadsDuringRedisOutage() {
        // POST /api/orders -> fail-closed 503 ProblemDetail
        webTestClient.post()
                .uri("/api/orders")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"currency\":\"USD\",\"items\":[]}")
                .exchange()
                .expectStatus().isEqualTo(503)
                .expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON)
                .expectBody()
                .jsonPath("$.status").isEqualTo(503)
                .jsonPath("$.errorCode").isEqualTo("RATE_LIMITER_UNAVAILABLE")
                .jsonPath("$.route").isEqualTo("orders-create");

        // GET /api/catalog/products -> fail-open 200 OK
        webTestClient.get()
                .uri("/api/catalog/products")
                .exchange()
                .expectStatus().isOk()
                .expectBody().jsonPath("$.items").isArray();

        // Both outage actions recorded in Prometheus metrics
        webTestClient.get()
                .uri("/actuator/prometheus")
                .exchange()
                .expectStatus().isOk()
                .expectBody(String.class)
                .value(body -> {
                    assertThat(body).contains("gateway_rate_limiter_errors_total");
                    assertThat(body).contains("action=\"fail_closed\"");
                    assertThat(body).contains("action=\"fail_open\"");
                });
    }
}
