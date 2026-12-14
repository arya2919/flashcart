package com.flashcart.gateway;

import com.flashcart.gateway.config.GatewayProperties;
import com.flashcart.gateway.ratelimit.TrustedRateLimitKeyResolver;
import com.flashcart.gateway.session.SignedSessionCodec;
import com.github.tomakehurst.wiremock.WireMockServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseCookie;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.EntityExchangeResult;
import org.springframework.test.web.reactive.server.WebTestClient;

import java.net.InetSocketAddress;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.matching;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "flashcart.gateway.identity.allow-unverified-user-header=false",
                "flashcart.gateway.session.enabled=true",
                "flashcart.gateway.session.signing-secret=test-signing-secret-with-at-least-32-bytes-0123456789",
                "flashcart.gateway.session.cookie-secure=false",
                "flashcart.gateway.session.allowed-origins=https://flashcart.arya.dev",
                "GATEWAY_CORS_ALLOWED_ORIGINS=https://flashcart.arya.dev",
                "flashcart.gateway.public-demo.allow-catalog-writes=false",
                "flashcart.gateway.public-demo.max-concurrent-order-creates-per-user=1",
                "flashcart.gateway.rate-limit.enabled=false",
                "management.health.redis.enabled=false"
        }
)
class PublicSecurityHardeningTest {

    private static WireMockServer catalogMock;
    private static WireMockServer orderMock;

    @BeforeAll
    static void startMocks() {
        catalogMock = new WireMockServer(wireMockConfig().dynamicPort());
        orderMock = new WireMockServer(wireMockConfig().dynamicPort());
        catalogMock.start();
        orderMock.start();
    }

    @AfterAll
    static void stopMocks() {
        if (catalogMock != null) {
            catalogMock.stop();
        }
        if (orderMock != null) {
            orderMock.stop();
        }
    }

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("flashcart.gateway.services.catalog-url", () -> "http://127.0.0.1:" + catalogMock.port());
        registry.add("flashcart.gateway.services.order-url", () -> "http://127.0.0.1:" + orderMock.port());
    }

    @Autowired
    private WebTestClient webTestClient;

    @org.springframework.boot.test.web.server.LocalServerPort
    private int port;

    @BeforeEach
    void resetMocks() {
        catalogMock.resetAll();
        orderMock.resetAll();
    }

    @Test
    void spoofedUserIdIsStrippedAndReplacedWithSignedAnonymousSession() {
        orderMock.stubFor(get(urlEqualTo("/orders")).willReturn(aResponse()
                .withStatus(200)
                .withHeader("Content-Type", "application/json")
                .withBody("{\"items\":[],\"totalElements\":0}")));

        EntityExchangeResult<byte[]> first = webTestClient.get()
                .uri("/api/orders")
                .header("X-User-Id", "victim-user-123")
                .header("X-Forwarded-Proto", "https")
                .exchange()
                .expectStatus().isOk()
                .expectBody().returnResult();

        ResponseCookie cookie = first.getResponseCookies().getFirst("fc_session");
        assertThat(cookie).isNotNull();
        assertThat(cookie.isHttpOnly()).isTrue();
        assertThat(cookie.isSecure()).isTrue();
        assertThat(cookie.getSameSite()).isEqualTo("Lax");
        assertThat(cookie.getPath()).isEqualTo("/api");

        String issuedSessionId = cookie.getValue().split("\\.")[0];
        assertThat(issuedSessionId).matches("^anon-[0-9a-f]{16}$");

        orderMock.verify(getRequestedFor(urlEqualTo("/orders"))
                .withHeader("X-User-Id", equalTo(issuedSessionId)));

        // Subsequent request with the valid cookie preserves the exact sessionId even if client spoofs X-User-Id
        webTestClient.get()
                .uri("/api/session")
                .cookie("fc_session", cookie.getValue())
                .header("X-User-Id", "attacker-spoof")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.userId").isEqualTo(issuedSessionId)
                .jsonPath("$.authMode").isEqualTo("ANONYMOUS_SIGNED_COOKIE")
                .jsonPath("$.editable").isEqualTo(false);
    }

    @Test
    void tamperedOrExpiredSessionCookieIsRejectedAndReissued() {
        EntityExchangeResult<byte[]> res = webTestClient.get()
                .uri("/api/session")
                .cookie("fc_session", "anon-0000000000000000.9999999999.invalid-signature")
                .exchange()
                .expectStatus().isOk()
                .expectBody().returnResult();

        ResponseCookie reissued = res.getResponseCookies().getFirst("fc_session");
        assertThat(reissued).isNotNull();
        assertThat(reissued.getValue()).doesNotStartWith("anon-0000000000000000.");

        SignedSessionCodec codec = new SignedSessionCodec(new GatewayProperties(
                GatewayProperties.Services.defaults(),
                new GatewayProperties.Identity(false),
                GatewayProperties.RateLimit.defaults(),
                new GatewayProperties.Session(
                        true,
                        "test-signing-secret-with-at-least-32-bytes-0123456789",
                        "fc_session",
                        60L,
                        true,
                        List.of()
                ),
                GatewayProperties.PublicDemo.defaults()
        ));
        SignedSessionCodec.IssuedSession issued = codec.issueSession(Instant.ofEpochSecond(1_000L));
        assertThat(codec.verifyToken(issued.token(), Instant.ofEpochSecond(1_030L))).isPresent();
        assertThat(codec.verifyToken(issued.token(), Instant.ofEpochSecond(1_061L))).isEmpty();
    }

    @Test
    void csrfProtectionRejectsCrossSiteMutationsAndAllowsTrustedOrigin() {
        orderMock.stubFor(post(urlEqualTo("/orders")).willReturn(aResponse()
                .withStatus(202)
                .withHeader("Content-Type", "application/json")
                .withBody("{\"id\":\"00000000-0000-0000-0000-000000000001\"}")));

        // 1. Cross-site Sec-Fetch-Site rejected
        webTestClient.post()
                .uri("/api/orders")
                .header("Sec-Fetch-Site", "cross-site")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{}")
                .exchange()
                .expectStatus().isForbidden()
                .expectBody()
                .jsonPath("$.errorCode").isEqualTo("CSRF_ORIGIN_REJECTED");

        // 2. Foreign Origin rejected
        webTestClient.post()
                .uri("/api/orders")
                .header(HttpHeaders.ORIGIN, "https://evil.example")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{}")
                .exchange()
                .expectStatus().isForbidden()
                .expectBody()
                .jsonPath("$.errorCode").isEqualTo("CSRF_ORIGIN_REJECTED");

        // 3. Allowed Origin succeeds
        webTestClient.post()
                .uri("/api/orders")
                .header(HttpHeaders.ORIGIN, "https://flashcart.arya.dev")
                .header("Sec-Fetch-Site", "same-origin")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{}")
                .exchange()
                .expectStatus().isAccepted();

        orderMock.verify(1, postRequestedFor(urlEqualTo("/orders"))
                .withHeader("X-User-Id", matching("^anon-[0-9a-f]{16}$")));
    }

    @Test
    void publicCatalogWritesAreBlockedWhileReadsRemainOpen() {
        catalogMock.stubFor(get(urlEqualTo("/products")).willReturn(aResponse()
                .withStatus(200)
                .withHeader("Content-Type", "application/json")
                .withBody("[]")));

        webTestClient.get()
                .uri("/api/catalog/products")
                .exchange()
                .expectStatus().isOk();

        webTestClient.post()
                .uri("/api/catalog/products")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"name\":\"vandalized\"}")
                .exchange()
                .expectStatus().isForbidden()
                .expectBody()
                .jsonPath("$.errorCode").isEqualTo("ENDPOINT_FORBIDDEN");

        webTestClient.delete()
                .uri("/api/catalog/products/123")
                .exchange()
                .expectStatus().isForbidden()
                .expectBody()
                .jsonPath("$.errorCode").isEqualTo("ENDPOINT_FORBIDDEN");
    }

    @Test
    void encodedPathTraversalAndInternalAdminPathsAreBlocked() {
        for (String path : List.of(
                "/api/orders/%2e%2e/admin",
                "/api/internal/inventory",
                "/api/payments/123",
                "/api/sim-gateway/mode",
                "/api/inventory/sku-1",
                "/api/orders/abc/timeline",
                "/api/orders/admin/dlt/replay",
                "/api/catalog/actuator/health"
        )) {
            webTestClient.get()
                    .uri(java.net.URI.create("http://127.0.0.1:" + port + path))
                    .exchange()
                    .expectStatus().isForbidden()
                    .expectBody()
                    .jsonPath("$.errorCode").isEqualTo("ENDPOINT_FORBIDDEN");
        }
    }

    @Test
    void signedSessionCodecFailsClosedWhenSecretIsMissingOrTooShort() {
        GatewayProperties shortSecretProps = new GatewayProperties(
                GatewayProperties.Services.defaults(),
                new GatewayProperties.Identity(false),
                GatewayProperties.RateLimit.defaults(),
                new GatewayProperties.Session(true, "too-short-secret", "fc_session", 3600L, true, List.of()),
                GatewayProperties.PublicDemo.defaults()
        );
        assertThatThrownBy(() -> new SignedSessionCodec(shortSecretProps))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("at least 32 bytes");
    }

    @Test
    void cidrTrustedProxiesHonorForwardedForWhileUntrustedPeersCannotSpoof() {
        GatewayProperties props = new GatewayProperties(
                GatewayProperties.Services.defaults(),
                new GatewayProperties.Identity(false),
                new GatewayProperties.RateLimit(
                        true,
                        250L,
                        List.of("10.42.0.0/16"),
                        new GatewayProperties.TierPolicy(20, 40, false),
                        new GatewayProperties.TierPolicy(2, 5, true),
                        new GatewayProperties.TierPolicy(10, 20, false),
                        new GatewayProperties.TierPolicy(5, 10, true)
                )
        );
        TrustedRateLimitKeyResolver resolver = new TrustedRateLimitKeyResolver(props);

        MockServerHttpRequest fromTraefik = MockServerHttpRequest.get("/api/search")
                .remoteAddress(new InetSocketAddress("10.42.1.19", 54321))
                .header("X-Forwarded-For", "203.0.113.42, 10.42.1.19")
                .build();
        assertThat(resolver.resolve(MockServerWebExchange.from(fromTraefik)).block())
                .isEqualTo("ip:203.0.113.42");

        MockServerHttpRequest fromUntrusted = MockServerHttpRequest.get("/api/search")
                .remoteAddress(new InetSocketAddress("198.51.100.7", 54321))
                .header("X-Forwarded-For", "203.0.113.99")
                .build();
        assertThat(resolver.resolve(MockServerWebExchange.from(fromUntrusted)).block())
                .isEqualTo("ip:198.51.100.7");
    }

    @Test
    void perSessionOrderCreateConcurrencyLimitRejectsExcessInFlightRequests() throws Exception {
        orderMock.stubFor(post(urlEqualTo("/orders")).willReturn(aResponse()
                .withFixedDelay(400)
                .withStatus(202)
                .withHeader("Content-Type", "application/json")
                .withBody("{\"id\":\"00000000-0000-0000-0000-000000000002\"}")));

        // Obtain a valid session cookie first
        ResponseCookie cookie = webTestClient.get()
                .uri("/api/session")
                .exchange()
                .expectStatus().isOk()
                .expectBody().returnResult()
                .getResponseCookies().getFirst("fc_session");
        assertThat(cookie).isNotNull();

        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            CountDownLatch start = new CountDownLatch(1);
            Future<Integer> req1 = pool.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                return webTestClient.post()
                        .uri("/api/orders")
                        .cookie("fc_session", cookie.getValue())
                        .contentType(MediaType.APPLICATION_JSON)
                        .bodyValue("{}")
                        .exchange()
                        .returnResult(String.class)
                        .getStatus().value();
            });
            Future<Integer> req2 = pool.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                Thread.sleep(60);
                return webTestClient.post()
                        .uri("/api/orders")
                        .cookie("fc_session", cookie.getValue())
                        .contentType(MediaType.APPLICATION_JSON)
                        .bodyValue("{}")
                        .exchange()
                        .returnResult(String.class)
                        .getStatus().value();
            });
            start.countDown();
            List<Integer> statuses = List.of(req1.get(10, TimeUnit.SECONDS), req2.get(10, TimeUnit.SECONDS));
            assertThat(statuses).containsExactlyInAnyOrder(202, 429);
        } finally {
            pool.shutdownNow();
        }
    }
}
