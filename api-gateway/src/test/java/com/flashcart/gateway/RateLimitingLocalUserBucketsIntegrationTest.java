package com.flashcart.gateway;

import com.github.tomakehurst.wiremock.WireMockServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
@Testcontainers
class RateLimitingLocalUserBucketsIntegrationTest {

    @Container
    static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:7.4-alpine"))
            .withExposedPorts(6379);

    private static WireMockServer orderMock;

    @BeforeAll
    static void startMock() {
        orderMock = new WireMockServer(wireMockConfig().dynamicPort());
        orderMock.start();
    }

    @AfterAll
    static void stopMock() {
        if (orderMock != null) {
            orderMock.stop();
        }
    }

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
        registry.add("flashcart.gateway.services.order-url", () -> "http://127.0.0.1:" + orderMock.port());
    }

    @Autowired
    private WebTestClient webTestClient;

    @BeforeEach
    void setupMock() {
        orderMock.resetAll();
        orderMock.stubFor(post(urlEqualTo("/orders"))
                .willReturn(aResponse()
                        .withStatus(202)
                        .withHeader("Content-Type", "application/json")
                        .withBody("{\"status\":\"PENDING\"}")));
    }

    @Test
    void maintainsIndependentTokenBucketsPerVerifiedLocalUser() {
        int alphaRejected = 0;
        for (int i = 0; i < 8; i++) {
            int status = webTestClient.post()
                    .uri("/api/orders")
                    .contentType(MediaType.APPLICATION_JSON)
                    .header("X-User-Id", "user-alpha")
                    .bodyValue("{\"currency\":\"USD\",\"items\":[]}")
                    .exchange()
                    .expectBody()
                    .returnResult()
                    .getStatus()
                    .value();
            if (status == 429) {
                alphaRejected++;
            }
        }
        assertThat(alphaRejected).isGreaterThanOrEqualTo(1);

        // Independent bucket: user-beta is completely unaffected by user-alpha's exhaustion
        webTestClient.post()
                .uri("/api/orders")
                .contentType(MediaType.APPLICATION_JSON)
                .header("X-User-Id", "user-beta")
                .bodyValue("{\"currency\":\"USD\",\"items\":[]}")
                .exchange()
                .expectStatus().isAccepted();
    }
}
