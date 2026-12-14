package com.flashcart.order;

import com.flashcart.order.api.dto.CreateOrderItemRequest;
import com.flashcart.order.api.dto.CreateOrderRequest;
import com.flashcart.order.api.dto.OrderResponse;
import com.flashcart.order.domain.Order.StatusTransition;
import com.flashcart.order.domain.OrderStatus;
import com.flashcart.order.repository.OrderJdbcRepository;
import com.flashcart.order.sse.OrderSsePublisher;
import com.flashcart.order.sse.OrderSseRegistry;
import com.github.tomakehurst.wiremock.WireMockServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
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
                "flashcart.order.sse.heartbeat-interval-ms=250",
                "flashcart.order.sse.max-connections-per-user-order=2",
                "flashcart.order.sse.max-connections-per-user=5",
                "flashcart.order.sse.max-global-connections=50"
        }
)
@Testcontainers
class OrderSseIntegrationTest {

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

    @LocalServerPort
    private int port;

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private OrderJdbcRepository orderJdbcRepository;

    @Autowired
    private OrderSsePublisher ssePublisher;

    @Autowired
    private OrderSseRegistry sseRegistry;

    @Autowired
    private PlatformTransactionManager transactionManager;

    private final HttpClient httpClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();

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
    void streamsPostCommitUpdatesPreventsRollbackEmissionReplaysOnReconnectAndEnforcesAuthAndLimits() throws Exception {
        UUID productId = UUID.randomUUID();
        stubCatalogProduct(productId, "SKU-SSE-1", "Streaming Headphones", 4500L, "USD");
        UUID orderId = createOrder("sse-owner", "idem-sse-1", productId, 1, 4500L);

        // 1. Authorization: non-owner gets 404, invalid Last-Event-ID gets 400
        HttpResponse<String> unauth = httpClient.send(
                HttpRequest.newBuilder(URI.create(baseUrl() + "/orders/" + orderId + "/events"))
                        .header("X-User-Id", "other-user")
                        .header("Accept", "text/event-stream")
                        .GET()
                        .build(),
                HttpResponse.BodyHandlers.ofString()
        );
        assertThat(unauth.statusCode()).isEqualTo(404);
        assertThat(unauth.body()).contains("ORDER_NOT_FOUND");

        HttpResponse<String> badCursor = httpClient.send(
                HttpRequest.newBuilder(URI.create(baseUrl() + "/orders/" + orderId + "/events"))
                        .header("X-User-Id", "sse-owner")
                        .header("Last-Event-ID", "not-a-number")
                        .header("Accept", "text/event-stream")
                        .GET()
                        .build(),
                HttpResponse.BodyHandlers.ofString()
        );
        assertThat(badCursor.statusCode()).isEqualTo(400);
        assertThat(badCursor.body()).contains("INVALID_LAST_EVENT_ID");

        // 2. Open live SSE stream, verify headers + initial Placed event + heartbeat
        HttpResponse<InputStream> streamResponse = httpClient.send(
                HttpRequest.newBuilder(URI.create(baseUrl() + "/orders/" + orderId + "/events"))
                        .header("X-User-Id", "sse-owner")
                        .header("Accept", "text/event-stream")
                        .GET()
                        .build(),
                HttpResponse.BodyHandlers.ofInputStream()
        );
        assertThat(streamResponse.statusCode()).isEqualTo(200);
        assertThat(streamResponse.headers().firstValue("Content-Type").orElse("")).startsWith("text/event-stream");
        assertThat(streamResponse.headers().firstValue("X-Accel-Buffering").orElse("")).isEqualTo("no");
        assertThat(streamResponse.headers().firstValue("Cache-Control").orElse("")).contains("no-cache");

        // 3. Connection limit: max-connections-per-user-order=2 -> 2nd succeeds, 3rd returns 429 with Retry-After
        HttpResponse<InputStream> secondStream = httpClient.send(
                HttpRequest.newBuilder(URI.create(baseUrl() + "/orders/" + orderId + "/events"))
                        .header("X-User-Id", "sse-owner")
                        .header("Accept", "text/event-stream")
                        .GET()
                        .build(),
                HttpResponse.BodyHandlers.ofInputStream()
        );
        assertThat(secondStream.statusCode()).isEqualTo(200);

        HttpResponse<String> thirdRejected = httpClient.send(
                HttpRequest.newBuilder(URI.create(baseUrl() + "/orders/" + orderId + "/events"))
                        .header("X-User-Id", "sse-owner")
                        .header("Accept", "text/event-stream")
                        .GET()
                        .build(),
                HttpResponse.BodyHandlers.ofString()
        );
        assertThat(thirdRejected.statusCode()).isEqualTo(429);
        assertThat(thirdRejected.headers().firstValue("Retry-After")).isPresent();
        assertThat(thirdRejected.body()).contains("TOO_MANY_CONNECTIONS");
        secondStream.body().close();

        // 4. Read events from first stream while committing transitions (and rolling back one!)
        List<SseFrame> liveFrames = new ArrayList<>();
        List<String> heartbeats = new ArrayList<>();

        CompletableFuture<Void> readerTask = CompletableFuture.runAsync(() -> {
            try (BufferedReader reader = new BufferedReader(
                    new InputStreamReader(streamResponse.body(), StandardCharsets.UTF_8))) {
                String line;
                String id = null;
                String event = null;
                StringBuilder data = new StringBuilder();
                while ((line = reader.readLine()) != null) {
                    if (line.startsWith(":")) {
                        heartbeats.add(line);
                    } else if (line.startsWith("id:")) {
                        id = line.substring(3).trim();
                    } else if (line.startsWith("event:")) {
                        event = line.substring(6).trim();
                    } else if (line.startsWith("data:")) {
                        data.append(line.substring(5).trim());
                    } else if (line.isEmpty() && !data.isEmpty()) {
                        liveFrames.add(new SseFrame(id, event, data.toString()));
                        id = null;
                        event = null;
                        data.setLength(0);
                    }
                }
            } catch (Exception ignored) {
                // Stream closed
            }
        });

        // Wait for initial Placed event + at least one heartbeat
        long deadline = System.currentTimeMillis() + 5_000;
        while ((liveFrames.isEmpty() || heartbeats.isEmpty()) && System.currentTimeMillis() < deadline) {
            Thread.sleep(50);
        }
        assertThat(liveFrames).hasSize(1);
        assertThat(liveFrames.getFirst().data()).contains("\"status\":\"Placed\"");
        assertThat(heartbeats).isNotEmpty();
        long placedSeq = Long.parseLong(liveFrames.getFirst().id());

        // 5. Rolled-back transaction must NOT emit any SSE event!
        TransactionTemplate txTemplate = new TransactionTemplate(transactionManager);
        try {
            txTemplate.executeWithoutResult(status -> {
                long seq = orderJdbcRepository.insertStatusHistory(new StatusTransition(
                        UUID.randomUUID(), orderId, OrderStatus.PENDING, OrderStatus.INVENTORY_RESERVED,
                        "simulated-rollback-reason", "test", Instant.now()
                ));
                ssePublisher.publishAfterCommit(orderId, seq, OrderStatus.INVENTORY_RESERVED, null, Instant.now());
                throw new RuntimeException("force rollback");
            });
        } catch (RuntimeException expected) {
            // Expected rollback
        }
        Thread.sleep(200);
        assertThat(liveFrames).hasSize(1);

        // 6. Commit INVENTORY_RESERVED (Processing), then PAYMENT_PENDING (collapsed!), then CONFIRMED (terminal!)
        commitTransition(txTemplate, orderId, OrderStatus.PENDING, OrderStatus.INVENTORY_RESERVED, "internal-secret-reason-1");
        commitTransition(txTemplate, orderId, OrderStatus.INVENTORY_RESERVED, OrderStatus.PAYMENT_PENDING, "internal-secret-reason-2");
        commitTransition(txTemplate, orderId, OrderStatus.PAYMENT_PENDING, OrderStatus.CONFIRMED, "internal-secret-reason-3");

        // Stream should complete cleanly upon terminal Confirmed event
        readerTask.get(5, TimeUnit.SECONDS);

        assertThat(liveFrames).hasSize(3);
        assertThat(liveFrames.get(0).data()).contains("\"status\":\"Placed\"");
        assertThat(liveFrames.get(1).data()).contains("\"status\":\"Processing\"");
        assertThat(liveFrames.get(2).data()).contains("\"status\":\"Confirmed\"");
        // Verify internal reasons are never exposed and event IDs strictly increase
        for (SseFrame frame : liveFrames) {
            assertThat(frame.event()).isEqualTo("order-status");
            assertThat(frame.data()).doesNotContain("internal-secret-reason");
        }
        long seq0 = Long.parseLong(liveFrames.get(0).id());
        long seq1 = Long.parseLong(liveFrames.get(1).id());
        long seq2 = Long.parseLong(liveFrames.get(2).id());
        assertThat(seq0).isEqualTo(placedSeq);
        assertThat(seq1).isGreaterThan(seq0);
        assertThat(seq2).isGreaterThan(seq1);

        // 7. Reconnect with Last-Event-ID = placedSeq -> replays ONLY Processing and Confirmed (no Placed, no duplicates)
        HttpResponse<String> replayResponse = httpClient.send(
                HttpRequest.newBuilder(URI.create(baseUrl() + "/orders/" + orderId + "/events"))
                        .header("X-User-Id", "sse-owner")
                        .header("Last-Event-ID", Long.toString(placedSeq))
                        .header("Accept", "text/event-stream")
                        .GET()
                        .build(),
                HttpResponse.BodyHandlers.ofString()
        );
        assertThat(replayResponse.statusCode()).isEqualTo(200);
        List<SseFrame> replayedFrames = parseFrames(replayResponse.body());
        assertThat(replayedFrames).hasSize(2);
        assertThat(replayedFrames.get(0).id()).isEqualTo(Long.toString(seq1));
        assertThat(replayedFrames.get(0).data()).contains("\"status\":\"Processing\"");
        assertThat(replayedFrames.get(1).id()).isEqualTo(Long.toString(seq2));
        assertThat(replayedFrames.get(1).data()).contains("\"status\":\"Confirmed\"");

        // 8. Registry cleans up after completion
        long cleanupDeadline = System.currentTimeMillis() + 3_000;
        while (sseRegistry.getActiveConnectionCount() > 0 && System.currentTimeMillis() < cleanupDeadline) {
            Thread.sleep(50);
        }
        assertThat(sseRegistry.getActiveConnectionCount()).isZero();
    }

    private void commitTransition(
            TransactionTemplate txTemplate,
            UUID orderId,
            OrderStatus from,
            OrderStatus to,
            String internalReason
    ) {
        txTemplate.executeWithoutResult(status -> {
            Instant now = Instant.now();
            jdbcTemplate.update(
                    "UPDATE orders SET status = ?, version = version + 1, updated_at = ? WHERE id = ?",
                    to.name(), java.sql.Timestamp.from(now), orderId
            );
            long seq = orderJdbcRepository.insertStatusHistory(new StatusTransition(
                    UUID.randomUUID(), orderId, from, to, internalReason, "test-saga", now
            ));
            ssePublisher.publishAfterCommit(orderId, seq, to, null, now);
        });
    }

    private List<SseFrame> parseFrames(String body) {
        List<SseFrame> frames = new ArrayList<>();
        String id = null;
        String event = null;
        StringBuilder data = new StringBuilder();
        for (String line : body.split("\r?\n")) {
            if (line.startsWith("id:")) {
                id = line.substring(3).trim();
            } else if (line.startsWith("event:")) {
                event = line.substring(6).trim();
            } else if (line.startsWith("data:")) {
                data.append(line.substring(5).trim());
            } else if (line.isEmpty() && !data.isEmpty()) {
                frames.add(new SseFrame(id, event, data.toString()));
                id = null;
                event = null;
                data.setLength(0);
            }
        }
        if (!data.isEmpty()) {
            frames.add(new SseFrame(id, event, data.toString()));
        }
        return frames;
    }

    private UUID createOrder(String userId, String idempotencyKey, UUID productId, int qty, long priceCents) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("X-User-Id", userId);
        headers.set("Idempotency-Key", idempotencyKey);
        CreateOrderRequest request = new CreateOrderRequest(
                "USD",
                List.of(new CreateOrderItemRequest(productId, qty, priceCents))
        );
        ResponseEntity<OrderResponse> response = restTemplate.postForEntity(
                "/orders",
                new HttpEntity<>(request, headers),
                OrderResponse.class
        );
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(response.getBody()).isNotNull();
        return response.getBody().id();
    }

    private void stubCatalogProduct(UUID productId, String sku, String name, long priceCents, String currency) {
        catalogMock.stubFor(get(urlEqualTo("/products/" + productId))
                .willReturn(aResponse()
                        .withStatus(200)
                        .withHeader("Content-Type", "application/json")
                        .withBody("""
                                {
                                  "id": "%s",
                                  "sku": "%s",
                                  "name": "%s",
                                  "priceCents": %d,
                                  "currency": "%s",
                                  "status": "ACTIVE"
                                }
                                """.formatted(productId, sku, name, priceCents, currency))));
    }

    private String baseUrl() {
        return "http://127.0.0.1:" + port;
    }

    private record SseFrame(String id, String event, String data) {
    }
}
