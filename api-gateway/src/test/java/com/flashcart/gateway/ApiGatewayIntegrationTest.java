package com.flashcart.gateway;

import com.github.tomakehurst.wiremock.WireMockServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

import java.net.ServerSocket;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.absent;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.matching;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "spring.cloud.gateway.server.webflux.httpclient.response-timeout=500ms",
                "spring.cloud.gateway.server.webflux.httpclient.connect-timeout=500",
                "management.health.redis.enabled=false"
        }
)
@AutoConfigureObservability
class ApiGatewayIntegrationTest {

    private static WireMockServer catalogMock;
    private static WireMockServer searchMock;
    private static WireMockServer cartMock;
    private static int closedPort;

    @BeforeAll
    static void startMocks() throws Exception {
        catalogMock = new WireMockServer(wireMockConfig().dynamicPort());
        searchMock = new WireMockServer(wireMockConfig().dynamicPort());
        cartMock = new WireMockServer(wireMockConfig().dynamicPort());
        catalogMock.start();
        searchMock.start();
        cartMock.start();
        try (ServerSocket socket = new ServerSocket(0)) {
            closedPort = socket.getLocalPort();
        }
    }

    @AfterAll
    static void stopMocks() {
        if (catalogMock != null) {
            catalogMock.stop();
        }
        if (searchMock != null) {
            searchMock.stop();
        }
        if (cartMock != null) {
            cartMock.stop();
        }
    }

    @DynamicPropertySource
    static void registerDownstreamUrls(DynamicPropertyRegistry registry) {
        registry.add("flashcart.gateway.services.catalog-url", () -> "http://127.0.0.1:" + catalogMock.port());
        registry.add("flashcart.gateway.services.search-url", () -> "http://127.0.0.1:" + searchMock.port());
        registry.add("flashcart.gateway.services.cart-url", () -> "http://127.0.0.1:" + cartMock.port());
        registry.add("flashcart.gateway.services.order-url", () -> "http://127.0.0.1:" + closedPort);
    }

    @Autowired
    private WebTestClient webTestClient;

    @BeforeEach
    void resetMocks() {
        catalogMock.resetAll();
        searchMock.resetAll();
        cartMock.resetAll();
    }

    @Test
    void routesAndRewritesPublicPathsAndPropagatesRequestIdWhileStrippingSensitiveHeaders() {
        catalogMock.stubFor(get(urlEqualTo("/products/123"))
                .willReturn(aResponse()
                        .withStatus(200)
                        .withHeader("Content-Type", "application/json")
                        .withBody("{\"id\":\"123\",\"name\":\"Keyboard\"}")));

        searchMock.stubFor(get(urlPathEqualTo("/search"))
                .withQueryParam("q", equalTo("laptop"))
                .willReturn(aResponse()
                        .withStatus(200)
                        .withHeader("Content-Type", "application/json")
                        .withBody("{\"items\":[]}")));

        cartMock.stubFor(post(urlEqualTo("/cart/items"))
                .willReturn(aResponse()
                        .withStatus(200)
                        .withHeader("Content-Type", "application/json")
                        .withBody("{\"items\":[]}")));

        // 1. Valid X-Request-Id preserved, X-User-Id / X-Admin-Token / X-Internal-Token stripped by default
        webTestClient.get()
                .uri("/api/catalog/products/123")
                .header("X-Request-Id", "req-abc-123")
                .header("X-User-Id", "spoofed-user")
                .header("X-Admin-Token", "secret-admin")
                .header("X-Internal-Token", "secret-internal")
                .exchange()
                .expectStatus().isOk()
                .expectHeader().valueEquals("X-Request-Id", "req-abc-123")
                .expectBody().jsonPath("$.name").isEqualTo("Keyboard");

        catalogMock.verify(getRequestedFor(urlEqualTo("/products/123"))
                .withHeader("X-Request-Id", equalTo("req-abc-123"))
                .withHeader("X-User-Id", absent())
                .withHeader("X-Admin-Token", absent())
                .withHeader("X-Internal-Token", absent()));

        // 2. Missing X-Request-Id generates a valid UUID and propagates to search-service
        webTestClient.get()
                .uri("/api/search?q=laptop")
                .exchange()
                .expectStatus().isOk()
                .expectHeader().value("X-Request-Id", id -> assertThat(id).matches("^[A-Za-z0-9._-]{1,64}$"));

        searchMock.verify(getRequestedFor(urlPathEqualTo("/search"))
                .withQueryParam("q", equalTo("laptop"))
                .withHeader("X-Request-Id", matching("^[A-Za-z0-9._-]{1,64}$")));

        // 3. Invalid X-Request-Id is replaced rather than forwarded
        webTestClient.post()
                .uri("/api/cart/items")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"productId\":\"p1\",\"quantity\":1}")
                .header("X-Request-Id", "invalid space!@#header")
                .exchange()
                .expectStatus().isOk()
                .expectHeader().value("X-Request-Id", id -> assertThat(id).doesNotContain("invalid"));

        cartMock.verify(postRequestedFor(urlEqualTo("/cart/items"))
                .withHeader("X-Request-Id", matching("^[0-9a-f-]{36}$")));
    }

    @Test
    void blocksInternalAdminPaymentInventoryAndDownstreamActuatorEndpoints() {
        String[] blockedPaths = {
                "/internal/products/export",
                "/api/catalog/internal/products/export",
                "/admin/reindex",
                "/api/search/admin/reindex",
                "/api/orders/admin/dlt/replay",
                "/api/orders/123/timeline",
                "/orders/123/timeline",
                "/api/payments/orders/123",
                "/payments/orders/123",
                "/api/inventory/SKU-1",
                "/inventory/SKU-1",
                "/api/catalog/actuator/health"
        };

        for (String path : blockedPaths) {
            webTestClient.get()
                    .uri(path)
                    .exchange()
                    .expectStatus().isForbidden()
                    .expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON)
                    .expectBody()
                    .jsonPath("$.status").isEqualTo(403)
                    .jsonPath("$.errorCode").isEqualTo("ENDPOINT_FORBIDDEN")
                    .jsonPath("$.requestId").isNotEmpty();
        }
    }

    @Test
    void enforcesRestrictedCorsForAllowedAndDisallowedOrigins() {
        // Allowed origin preflight succeeds
        webTestClient.options()
                .uri("/api/catalog/products")
                .header(HttpHeaders.ORIGIN, "http://localhost:3000")
                .header(HttpHeaders.ACCESS_CONTROL_REQUEST_METHOD, "GET")
                .header(HttpHeaders.ACCESS_CONTROL_REQUEST_HEADERS, "X-Request-Id,Idempotency-Key")
                .exchange()
                .expectStatus().isOk()
                .expectHeader().valueEquals(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN, "http://localhost:3000");

        // Disallowed origin preflight rejected with 403
        webTestClient.options()
                .uri("/api/catalog/products")
                .header(HttpHeaders.ORIGIN, "https://evil.example.com")
                .header(HttpHeaders.ACCESS_CONTROL_REQUEST_METHOD, "GET")
                .exchange()
                .expectStatus().isForbidden();
    }

    @Test
    void returnsProblemDetailForDownstreamConnectionFailureAndTimeoutAndExposesMetrics() {
        // 502 Bad Gateway when downstream port is closed (order-service points to closedPort)
        webTestClient.get()
                .uri("/api/orders")
                .header("X-Request-Id", "req-502-check")
                .exchange()
                .expectStatus().isEqualTo(502)
                .expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON)
                .expectHeader().valueEquals("X-Request-Id", "req-502-check")
                .expectBody()
                .jsonPath("$.status").isEqualTo(502)
                .jsonPath("$.errorCode").isEqualTo("DOWNSTREAM_BAD_GATEWAY")
                .jsonPath("$.requestId").isEqualTo("req-502-check");

        // 504 Gateway Timeout when downstream exceeds 500ms response-timeout
        catalogMock.stubFor(get(urlEqualTo("/categories"))
                .willReturn(aResponse()
                        .withStatus(200)
                        .withFixedDelay(1500)
                        .withBody("[]")));

        webTestClient.get()
                .uri("/api/catalog/categories")
                .header("X-Request-Id", "req-504-check")
                .exchange()
                .expectStatus().isEqualTo(504)
                .expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON)
                .expectHeader().valueEquals("X-Request-Id", "req-504-check")
                .expectBody()
                .jsonPath("$.status").isEqualTo(504)
                .jsonPath("$.errorCode").isEqualTo("DOWNSTREAM_TIMEOUT")
                .jsonPath("$.requestId").isEqualTo("req-504-check");

        // Actuator health & prometheus metrics
        webTestClient.get()
                .uri("/actuator/health")
                .exchange()
                .expectStatus().isOk()
                .expectBody().jsonPath("$.status").isEqualTo("UP");

        webTestClient.get()
                .uri("/actuator/prometheus")
                .exchange()
                .expectStatus().isOk()
                .expectBody(String.class)
                .value(body -> assertThat(body).contains("gateway_downstream_errors_total"));
    }
}
