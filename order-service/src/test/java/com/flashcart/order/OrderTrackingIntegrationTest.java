package com.flashcart.order;

import com.flashcart.order.api.dto.CreateOrderItemRequest;
import com.flashcart.order.api.dto.CreateOrderRequest;
import com.flashcart.order.api.dto.OrderResponse;
import com.flashcart.order.tracking.OrderTrackingDtos.OrderStatusResponse;
import com.flashcart.order.tracking.OrderTrackingDtos.OrderTimelineResponse;
import com.flashcart.order.tracking.PublicOrderStatus;
import com.github.tomakehurst.wiremock.WireMockServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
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

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "flashcart.order.admin.token=tracking-admin-secret",
                "flashcart.outbox.relay.enabled=false",
                "flashcart.outbox.topic.auto-create=false",
                "spring.kafka.admin.auto-create=false",
                "flashcart.order.saga.enabled=false",
                "flashcart.order.saga.watchdog-enabled=false"
        }
)
@Testcontainers
class OrderTrackingIntegrationTest {

    private static final String ADMIN_TOKEN = "tracking-admin-secret";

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
    void verifiesOwnershipBeforeEtag304RevalidationEtagChangeChronologicalHistoryCompensationAndAdminTimeline() {
        UUID productId = UUID.randomUUID();
        stubProduct(productId, "TRK-SKU-1", 4999L);

        HttpHeaders createHeaders = new HttpHeaders();
        createHeaders.setContentType(MediaType.APPLICATION_JSON);
        createHeaders.set("X-User-Id", "alice");
        createHeaders.set("Idempotency-Key", "trk-idem-" + UUID.randomUUID());
        ResponseEntity<OrderResponse> created = restTemplate.exchange(
                "/orders", HttpMethod.POST,
                new HttpEntity<>(new CreateOrderRequest("USD", List.of(new CreateOrderItemRequest(productId, 1, 4999L))), createHeaders),
                OrderResponse.class
        );
        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        UUID orderId = created.getBody().id();

        // 1. Owner gets 200 OK with Placed status, strong ETag, private cache revalidation, and zero internal reason
        ResponseEntity<OrderStatusResponse> status1 = getStatus("alice", orderId, null, OrderStatusResponse.class);
        assertThat(status1.getStatusCode()).isEqualTo(HttpStatus.OK);
        String etag1 = status1.getHeaders().getETag();
        assertThat(etag1).isNotBlank().startsWith("\"").endsWith("\"");
        assertThat(status1.getHeaders().getCacheControl()).contains("private").contains("no-cache");
        assertThat(status1.getHeaders().getVary()).contains("X-User-Id");
        assertThat(status1.getBody().status()).isEqualTo(PublicOrderStatus.Placed);
        assertThat(status1.getBody().history()).hasSize(1);
        assertThat(status1.getBody().history().getFirst().status()).isEqualTo(PublicOrderStatus.Placed);

        // 2. Owner with matching If-None-Match gets 304 Not Modified with empty body
        ResponseEntity<String> notMod = getStatus("alice", orderId, etag1, String.class);
        assertThat(notMod.getStatusCode()).isEqualTo(HttpStatus.NOT_MODIFIED);
        assertThat(notMod.getHeaders().getETag()).isEqualTo(etag1);
        assertThat(notMod.getBody()).isNull();

        // 3. Different user gets 404 EVEN when supplying the valid ETag (authorization precedes ETag check!)
        ResponseEntity<String> bobAttempt = getStatus("bob", orderId, etag1, String.class);
        assertThat(bobAttempt.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);

        // 4. Advance order through INVENTORY_RESERVED -> PAYMENT_PENDING with internal reason & COMPENSATING_INVENTORY
        Instant t1 = Instant.now().plusSeconds(5);
        Instant t2 = Instant.now().plusSeconds(10);
        jdbcTemplate.update(
                "INSERT INTO order_status_history (id, order_id, previous_status, new_status, reason, changed_by, created_at) VALUES (?, ?, 'PENDING', 'INVENTORY_RESERVED', 'INTERNAL_STOCK_LOCK_OK', 'saga-orchestrator', ?)",
                UUID.randomUUID(), orderId, Timestamp.from(t1)
        );
        jdbcTemplate.update(
                "INSERT INTO order_status_history (id, order_id, previous_status, new_status, reason, changed_by, created_at) VALUES (?, ?, 'INVENTORY_RESERVED', 'PAYMENT_PENDING', 'INTERNAL_GATEWAY_CHARGE_SENT', 'saga-orchestrator', ?)",
                UUID.randomUUID(), orderId, Timestamp.from(t2)
        );
        jdbcTemplate.update(
                "UPDATE orders SET status = 'PAYMENT_PENDING', version = version + 2, updated_at = ? WHERE id = ?",
                Timestamp.from(t2), orderId
        );
        jdbcTemplate.update(
                "UPDATE saga_state SET status = 'MANUAL_INTERVENTION', current_step = 'MANUAL_INTERVENTION', failure_reason = 'SECRET_GATEWAY_STACKTRACE', updated_at = ? WHERE order_id = ?",
                Timestamp.from(t2), orderId
        );

        // ETag changes, status stays non-terminal Processing during MANUAL_INTERVENTION, history collapses & hides internal reasons
        ResponseEntity<String> rawStatus2 = getStatus("alice", orderId, etag1, String.class);
        assertThat(rawStatus2.getStatusCode()).isEqualTo(HttpStatus.OK);
        String etag2 = rawStatus2.getHeaders().getETag();
        assertThat(etag2).isNotEqualTo(etag1);
        assertThat(rawStatus2.getBody())
                .contains("\"status\":\"Processing\"")
                .doesNotContain("INTERNAL_STOCK_LOCK_OK")
                .doesNotContain("INTERNAL_GATEWAY_CHARGE_SENT")
                .doesNotContain("SECRET_GATEWAY_STACKTRACE")
                .doesNotContain("MANUAL_INTERVENTION");

        ResponseEntity<OrderStatusResponse> parsedStatus2 = getStatus("alice", orderId, null, OrderStatusResponse.class);
        assertThat(parsedStatus2.getBody().history())
                .extracting(e -> e.status())
                .containsExactly(PublicOrderStatus.Placed, PublicOrderStatus.Processing);
        assertThat(parsedStatus2.getBody().history().get(0).occurredAt())
                .isBeforeOrEqualTo(parsedStatus2.getBody().history().get(1).occurredAt());

        // 5. Admin timeline requires valid X-Admin-Token (401 without or with wrong token)
        assertThat(getTimeline(null, orderId, String.class).getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
        assertThat(getTimeline("wrong-secret", orderId, String.class).getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);

        // Valid admin token gets complete internal Saga timeline
        ResponseEntity<OrderTimelineResponse> timelineResp = getTimeline(ADMIN_TOKEN, orderId, OrderTimelineResponse.class);
        assertThat(timelineResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        OrderTimelineResponse timeline = timelineResp.getBody();
        assertThat(timeline).isNotNull();
        assertThat(timeline.userId()).isEqualTo("alice");
        assertThat(timeline.internalStatus()).isEqualTo("PAYMENT_PENDING");
        assertThat(timeline.publicStatus()).isEqualTo(PublicOrderStatus.Processing);
        assertThat(timeline.saga()).isNotNull();
        assertThat(timeline.saga().status()).isEqualTo("MANUAL_INTERVENTION");
        assertThat(timeline.saga().failureReason()).isEqualTo("SECRET_GATEWAY_STACKTRACE");
        assertThat(timeline.statusHistory()).hasSize(3);
        assertThat(timeline.outboxEvents()).isNotEmpty();
    }

    private <T> ResponseEntity<T> getStatus(String userId, UUID orderId, String ifNoneMatch, Class<T> type) {
        HttpHeaders headers = new HttpHeaders();
        headers.set("X-User-Id", userId);
        if (ifNoneMatch != null) {
            headers.set(HttpHeaders.IF_NONE_MATCH, ifNoneMatch);
        }
        return restTemplate.exchange(
                "/orders/" + orderId + "/status",
                HttpMethod.GET,
                new HttpEntity<>(headers),
                type
        );
    }

    private <T> ResponseEntity<T> getTimeline(String adminToken, UUID orderId, Class<T> type) {
        HttpHeaders headers = new HttpHeaders();
        if (adminToken != null) {
            headers.set("X-Admin-Token", adminToken);
        }
        return restTemplate.exchange(
                "/orders/" + orderId + "/timeline",
                HttpMethod.GET,
                new HttpEntity<>(headers),
                type
        );
    }

    private void stubProduct(UUID id, String sku, long priceCents) {
        String body = """
                {
                  "id": "%s",
                  "sku": "%s",
                  "name": "Tracking Widget",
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
        catalogMock.stubFor(get(urlEqualTo("/products/" + id))
                .willReturn(aResponse()
                        .withStatus(200)
                        .withHeader("Content-Type", "application/json")
                        .withBody(body)));
    }
}
