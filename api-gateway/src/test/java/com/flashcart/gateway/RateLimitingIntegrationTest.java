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
import org.springframework.test.web.reactive.server.EntityExchangeResult;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.util.ArrayList;
import java.util.List;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureObservability
@Testcontainers
class RateLimitingIntegrationTest {

    @Container
    static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:7.4-alpine"))
            .withExposedPorts(6379);

    private static WireMockServer orderMock;
    private static WireMockServer catalogMock;

    @BeforeAll
    static void startMocks() {
        orderMock = new WireMockServer(wireMockConfig().dynamicPort());
        catalogMock = new WireMockServer(wireMockConfig().dynamicPort());
        orderMock.start();
        catalogMock.start();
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
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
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
                .willReturn(aResponse()
                        .withStatus(202)
                        .withHeader("Content-Type", "application/json")
                        .withBody("{\"status\":\"PENDING\"}")));
        catalogMock.stubFor(get(urlEqualTo("/products"))
                .willReturn(aResponse()
                        .withStatus(200)
                        .withHeader("Content-Type", "application/json")
                        .withBody("{\"items\":[]}")));
    }

    @Test
    void enforcesOrderCreateBurstPreventsHeaderSpoofingReplenishesTokensAndEmitsMetrics() throws Exception {
        int accepted = 0;
        int rejected = 0;
        EntityExchangeResult<byte[]> first429 = null;

        // 8 rapid requests with rotating spoofed X-Forwarded-For and X-User-Id (default profile ignores both!)
        for (int i = 1; i <= 8; i++) {
            EntityExchangeResult<byte[]> result = webTestClient.post()
                    .uri("/api/orders")
                    .contentType(MediaType.APPLICATION_JSON)
                    .header("X-Forwarded-For", "198.51.100." + i)
                    .header("X-User-Id", "spoofed-user-" + i)
                    .bodyValue("{\"currency\":\"USD\",\"items\":[]}")
                    .exchange()
                    .expectBody()
                    .returnResult();

            int status = result.getStatus().value();
            if (status == 202) {
                accepted++;
            } else if (status == 429) {
                rejected++;
                if (first429 == null) {
                    first429 = result;
                }
            }
        }

        // Burst capacity is 5 at 2 req/s; all 8 hit the same peer-IP bucket despite spoofed headers
        assertThat(accepted).isBetween(5, 7);
        assertThat(rejected).isGreaterThanOrEqualTo(1);
        assertThat(first429).isNotNull();
        assertThat(first429.getResponseHeaders().getFirst(HttpHeaders.RETRY_AFTER)).isEqualTo("1");
        assertThat(first429.getResponseHeaders().getContentType()).isEqualTo(MediaType.APPLICATION_PROBLEM_JSON);
        String problemBody = new String(first429.getResponseBody());
        assertThat(problemBody).contains("\"errorCode\":\"RATE_LIMITED\"").contains("\"route\":\"orders-create\"");

        // Wait 1100ms for >= 2 tokens to replenish at 2 req/s -> next POST /api/orders succeeds
        Thread.sleep(1100L);
        webTestClient.post()
                .uri("/api/orders")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"currency\":\"USD\",\"items\":[]}")
                .exchange()
                .expectStatus().isAccepted();

        // Controlled read burst on GET /api/catalog/products (20 req/s, burst 40)
        // Send 75 rapid requests so burst (40) + at most one 1-second refill (+20) is deterministically exceeded
        List<Integer> readStatuses = new ArrayList<>();
        for (int i = 0; i < 75; i++) {
            int status = webTestClient.get()
                    .uri("/api/catalog/products")
                    .exchange()
                    .expectBody()
                    .returnResult()
                    .getStatus()
                    .value();
            readStatuses.add(status);
        }
        long readsAccepted = readStatuses.stream().filter(s -> s == 200).count();
        long readsRejected = readStatuses.stream().filter(s -> s == 429).count();
        assertThat(readsAccepted).isGreaterThanOrEqualTo(40L);
        assertThat(readsRejected).isGreaterThanOrEqualTo(1L);

        // Verify Prometheus metrics exported
        webTestClient.get()
                .uri("/actuator/prometheus")
                .exchange()
                .expectStatus().isOk()
                .expectBody(String.class)
                .value(body -> {
                    assertThat(body).contains("gateway_rate_limited_total");
                    assertThat(body).contains("route=\"orders-create\"");
                    assertThat(body).contains("route=\"catalog-products-read\"");
                });
    }
}
