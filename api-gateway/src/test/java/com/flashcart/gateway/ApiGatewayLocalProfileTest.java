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

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.absent;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class ApiGatewayLocalProfileTest {

    private static WireMockServer cartMock;

    @BeforeAll
    static void startMock() {
        cartMock = new WireMockServer(wireMockConfig().dynamicPort());
        cartMock.start();
    }

    @AfterAll
    static void stopMock() {
        if (cartMock != null) {
            cartMock.stop();
        }
    }

    @DynamicPropertySource
    static void registerCartUrl(DynamicPropertyRegistry registry) {
        registry.add("flashcart.gateway.services.cart-url", () -> "http://127.0.0.1:" + cartMock.port());
    }

    @Autowired
    private WebTestClient webTestClient;

    @BeforeEach
    void resetMock() {
        cartMock.resetAll();
    }

    @Test
    void localProfileForwardsValidUserIdRejectsMalformedUserIdAndStillStripsAdminToken() {
        cartMock.stubFor(get(urlEqualTo("/cart"))
                .willReturn(aResponse()
                        .withStatus(200)
                        .withHeader("Content-Type", "application/json")
                        .withBody("{\"items\":[]}")));

        webTestClient.get()
                .uri("/api/cart")
                .header("X-User-Id", "local-dev-user-1")
                .header("X-Admin-Token", "should-be-stripped")
                .exchange()
                .expectStatus().isOk();

        cartMock.verify(getRequestedFor(urlEqualTo("/cart"))
                .withHeader("X-User-Id", equalTo("local-dev-user-1"))
                .withHeader("X-Admin-Token", absent()));

        webTestClient.get()
                .uri("/api/cart")
                .header("X-User-Id", "invalid user!@#")
                .exchange()
                .expectStatus().isBadRequest()
                .expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON)
                .expectBody()
                .jsonPath("$.errorCode").isEqualTo("INVALID_USER_ID");
    }
}
