package com.flashcart.order;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.order.api.controller.OrderController;
import com.flashcart.order.api.dto.CreateOrderItemRequest;
import com.flashcart.order.api.dto.CreateOrderRequest;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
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

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "spring.datasource.hikari.maximum-pool-size=20",
                "spring.datasource.hikari.connection-timeout=30000",
                "flashcart.order.saga.enabled=false",
                "flashcart.order.saga.watchdog-enabled=false",
                "flashcart.outbox.relay.enabled=false",
                "flashcart.outbox.topic.auto-create=false"
        }
)
@AutoConfigureObservability
@Testcontainers
class OrderApiIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16.16-alpine");

    static WireMockServer catalogWireMock;

    @BeforeAll
    static void startWireMock() {
        catalogWireMock = new WireMockServer(WireMockConfiguration.wireMockConfig().dynamicPort());
        catalogWireMock.start();
    }

    @AfterAll
    static void stopWireMock() {
        if (catalogWireMock != null) {
            catalogWireMock.stop();
        }
    }

    @DynamicPropertySource
    static void registerCatalogUrl(DynamicPropertyRegistry registry) {
        registry.add("flashcart.order.catalog.base-url", () -> catalogWireMock.baseUrl());
    }

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    @BeforeEach
    void setUp() {
        catalogWireMock.resetAll();
        cleanTables();
    }

    @AfterEach
    void tearDown() {
        jdbcTemplate.execute("DROP TRIGGER IF EXISTS trg_fail_outbox_insert ON outbox_event");
        jdbcTemplate.execute("DROP FUNCTION IF EXISTS fail_outbox_insert()");
        cleanTables();
    }

    @Test
    void createsOrderWithAuthoritativeSnapshotsAtomicOutboxAndEnforcesOwnership() throws Exception {
        UUID p1 = UUID.randomUUID();
        UUID p2 = UUID.randomUUID();
        stubCatalogProduct(p1, "SKU-KB-01", "Mechanical Keyboard", 12999L, "USD", "ACTIVE");
        stubCatalogProduct(p2, "SKU-MS-02", "Wireless Mouse", 4950L, "USD", "ACTIVE");

        CreateOrderRequest req = new CreateOrderRequest("USD", List.of(
                new CreateOrderItemRequest(p1, 1, 12999L),
                new CreateOrderItemRequest(p2, 2, 4950L)
        ));

        ResponseEntity<String> created = postOrder("user-alice", "idem-create-1", req);
        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);

        JsonNode body = objectMapper.readTree(created.getBody());
        UUID orderId = UUID.fromString(body.path("id").asText());
        assertThat(body.path("userId").asText()).isEqualTo("user-alice");
        assertThat(body.path("status").asText()).isEqualTo("PENDING");
        assertThat(body.path("currency").asText()).isEqualTo("USD");
        // Server-calculated total: 12999 * 1 + 4950 * 2 = 22899 cents
        assertThat(body.path("totalCents").asLong()).isEqualTo(22899L);
        assertThat(body.path("version").asLong()).isZero();
        assertThat(body.path("items")).hasSize(2);
        assertThat(body.path("history")).hasSize(1);
        assertThat(body.path("history").get(0).path("previousStatus").isNull()).isTrue();
        assertThat(body.path("history").get(0).path("newStatus").asText()).isEqualTo("PENDING");

        // Verify atomic outbox_event row written with EventEnvelope
        String outboxPayload = jdbcTemplate.queryForObject(
                "SELECT payload::text FROM outbox_event WHERE aggregate_id = ? AND event_type = 'OrderCreated'",
                String.class, orderId
        );
        JsonNode envelope = objectMapper.readTree(outboxPayload);
        assertThat(envelope.path("eventType").asText()).isEqualTo("OrderCreated");
        assertThat(envelope.path("source").asText()).isEqualTo("order-service");
        assertThat(envelope.path("payload").path("totalCents").asLong()).isEqualTo(22899L);

        // Mutate catalog price after order creation -> GET /orders/{id} MUST keep immutable snapshot!
        stubCatalogProduct(p1, "SKU-KB-01", "Renamed Keyboard", 19999L, "USD", "ACTIVE");
        ResponseEntity<String> fetched = getOrder("user-alice", orderId);
        assertThat(fetched.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(objectMapper.readTree(fetched.getBody()).path("totalCents").asLong()).isEqualTo(22899L);

        // Ownership enforcement: user-bob cannot read user-alice's order
        ResponseEntity<String> bobRead = getOrder("user-bob", orderId);
        assertThat(bobRead.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(objectMapper.readTree(bobRead.getBody()).path("errorCode").asText()).isEqualTo("ORDER_NOT_FOUND");

        // GET /orders?page=0&size=10 returns only caller's orders
        ResponseEntity<String> aliceList = listOrders("user-alice", 0, 10);
        assertThat(aliceList.getStatusCode()).isEqualTo(HttpStatus.OK);
        JsonNode alicePage = objectMapper.readTree(aliceList.getBody());
        assertThat(alicePage.path("totalElements").asLong()).isEqualTo(1L);
        assertThat(alicePage.path("items")).hasSize(1);

        ResponseEntity<String> bobList = listOrders("user-bob", 0, 10);
        assertThat(objectMapper.readTree(bobList.getBody()).path("totalElements").asLong()).isZero();
    }

    @Test
    void rejectsPriceDriftCurrencyDriftUnavailableProductsMixedCurrencyAndCatalogOutage() throws Exception {
        UUID activeUsd = UUID.randomUUID();
        UUID activeEur = UUID.randomUUID();
        UUID inactiveId = UUID.randomUUID();
        UUID missingId = UUID.randomUUID();
        UUID errorId = UUID.randomUUID();

        stubCatalogProduct(activeUsd, "SKU-USD", "USD Item", 2500L, "USD", "ACTIVE");
        stubCatalogProduct(activeEur, "SKU-EUR", "EUR Item", 2500L, "EUR", "ACTIVE");
        stubCatalogProduct(inactiveId, "SKU-OFF", "Retired Item", 1000L, "USD", "INACTIVE");
        catalogWireMock.stubFor(get(urlEqualTo("/products/" + missingId))
                .willReturn(aResponse().withStatus(404)));
        catalogWireMock.stubFor(get(urlEqualTo("/products/" + errorId))
                .willReturn(aResponse().withStatus(503)));

        // Price drift -> 409 PRICE_MISMATCH
        ResponseEntity<String> priceDrift = postOrder("user-1", "idem-drift-price",
                new CreateOrderRequest("USD", List.of(new CreateOrderItemRequest(activeUsd, 1, 2000L))));
        assertThat(priceDrift.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        JsonNode priceProblem = objectMapper.readTree(priceDrift.getBody());
        assertThat(priceProblem.path("errorCode").asText()).isEqualTo("PRICE_MISMATCH");
        assertThat(priceProblem.path("expectedUnitPriceCents").asLong()).isEqualTo(2000L);
        assertThat(priceProblem.path("currentUnitPriceCents").asLong()).isEqualTo(2500L);

        // Currency drift -> 409 CURRENCY_MISMATCH
        ResponseEntity<String> currencyDrift = postOrder("user-1", "idem-drift-curr",
                new CreateOrderRequest("EUR", List.of(new CreateOrderItemRequest(activeUsd, 1, 2500L))));
        assertThat(currencyDrift.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(objectMapper.readTree(currencyDrift.getBody()).path("errorCode").asText())
                .isEqualTo("CURRENCY_MISMATCH");

        // Mixed-currency basket -> 422 MIXED_CURRENCY_ORDER
        ResponseEntity<String> mixed = postOrder("user-1", "idem-mixed",
                new CreateOrderRequest(List.of(
                        new CreateOrderItemRequest(activeUsd, 1),
                        new CreateOrderItemRequest(activeEur, 1)
                )));
        assertThat(mixed.getStatusCode()).isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY);
        assertThat(objectMapper.readTree(mixed.getBody()).path("errorCode").asText()).isEqualTo("MIXED_CURRENCY_ORDER");

        // Inactive product -> 422 PRODUCT_INACTIVE
        ResponseEntity<String> inactive = postOrder("user-1", "idem-inactive",
                new CreateOrderRequest(List.of(new CreateOrderItemRequest(inactiveId, 1))));
        assertThat(inactive.getStatusCode()).isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY);
        assertThat(objectMapper.readTree(inactive.getBody()).path("errorCode").asText()).isEqualTo("PRODUCT_INACTIVE");

        // Missing product -> 422 PRODUCT_NOT_FOUND
        ResponseEntity<String> missing = postOrder("user-1", "idem-missing",
                new CreateOrderRequest(List.of(new CreateOrderItemRequest(missingId, 1))));
        assertThat(missing.getStatusCode()).isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY);
        assertThat(objectMapper.readTree(missing.getBody()).path("errorCode").asText()).isEqualTo("PRODUCT_NOT_FOUND");

        // Catalog outage -> 503 CATALOG_UNAVAILABLE
        ResponseEntity<String> outage = postOrder("user-1", "idem-outage",
                new CreateOrderRequest(List.of(new CreateOrderItemRequest(errorId, 1))));
        assertThat(outage.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(objectMapper.readTree(outage.getBody()).path("errorCode").asText()).isEqualTo("CATALOG_UNAVAILABLE");

        // Zero orders persisted for all rejected requests
        assertThat(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM orders", Integer.class)).isZero();
    }

    @Test
    void replaysBeforeCatalogValidationDetectsPayloadConflictAndIsolatesUsers() throws Exception {
        UUID productId = UUID.randomUUID();
        stubCatalogProduct(productId, "SKU-REPLAY", "Headphones", 8900L, "USD", "ACTIVE");

        CreateOrderRequest req = new CreateOrderRequest("USD", List.of(
                new CreateOrderItemRequest(productId, 1, 8900L)
        ));

        ResponseEntity<String> first = postOrder("user-alice", "shared-key-1", req);
        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        UUID aliceOrderId = UUID.fromString(objectMapper.readTree(first.getBody()).path("id").asText());

        // Reset WireMock and make catalog return 503 -> replay MUST still return 200 OK with ZERO catalog calls!
        catalogWireMock.resetRequests();
        catalogWireMock.stubFor(get(urlEqualTo("/products/" + productId))
                .willReturn(aResponse().withStatus(503)));

        ResponseEntity<String> replay = postOrder("user-alice", "shared-key-1", req);
        assertThat(replay.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(objectMapper.readTree(replay.getBody()).path("id").asText()).isEqualTo(aliceOrderId.toString());
        catalogWireMock.verify(0, getRequestedFor(urlEqualTo("/products/" + productId)));

        // Same user + same key + different payload -> 409 IDEMPOTENCY_CONFLICT (also zero catalog calls!)
        CreateOrderRequest differentPayload = new CreateOrderRequest("USD", List.of(
                new CreateOrderItemRequest(productId, 2, 8900L)
        ));
        ResponseEntity<String> conflict = postOrder("user-alice", "shared-key-1", differentPayload);
        assertThat(conflict.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(objectMapper.readTree(conflict.getBody()).path("errorCode").asText()).isEqualTo("IDEMPOTENCY_CONFLICT");
        catalogWireMock.verify(0, getRequestedFor(urlEqualTo("/products/" + productId)));

        // Different user + same Idempotency-Key -> isolated, creates a separate order
        stubCatalogProduct(productId, "SKU-REPLAY", "Headphones", 8900L, "USD", "ACTIVE");
        ResponseEntity<String> bobOrder = postOrder("user-bob", "shared-key-1", req);
        assertThat(bobOrder.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(objectMapper.readTree(bobOrder.getBody()).path("id").asText()).isNotEqualTo(aliceOrderId.toString());
    }

    @Test
    void twentyConcurrentIdenticalPostsCreateExactlyOneOrder() throws Exception {
        UUID productId = UUID.randomUUID();
        stubCatalogProduct(productId, "SKU-CONC", "Flash Deal Watch", 15000L, "USD", "ACTIVE");

        final int concurrency = 20;
        CreateOrderRequest req = new CreateOrderRequest("USD", List.of(
                new CreateOrderItemRequest(productId, 2, 15000L)
        ));

        CountDownLatch ready = new CountDownLatch(concurrency);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<ResponseEntity<String>>> futures = new ArrayList<>(concurrency);

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < concurrency; i++) {
                futures.add(executor.submit(() -> {
                    ready.countDown();
                    if (!start.await(15, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("Start gate timed out");
                    }
                    return postOrder("user-burst", "idem-burst-20", req);
                }));
            }
            assertThat(ready.await(15, TimeUnit.SECONDS)).isTrue();
            start.countDown();

            int createdCount = 0;
            int replayedCount = 0;
            String canonicalOrderId = null;

            for (Future<ResponseEntity<String>> f : futures) {
                ResponseEntity<String> resp = f.get(30, TimeUnit.SECONDS);
                if (resp.getStatusCode() == HttpStatus.ACCEPTED) {
                    createdCount++;
                } else if (resp.getStatusCode() == HttpStatus.OK) {
                    replayedCount++;
                } else {
                    throw new AssertionError("Unexpected status: " + resp.getStatusCode() + " body=" + resp.getBody());
                }
                String id = objectMapper.readTree(resp.getBody()).path("id").asText();
                if (canonicalOrderId == null) {
                    canonicalOrderId = id;
                } else {
                    assertThat(id).isEqualTo(canonicalOrderId);
                }
            }

            assertThat(createdCount).isEqualTo(1);
            assertThat(replayedCount).isEqualTo(concurrency - 1);
        }

        assertThat(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM orders", Integer.class)).isEqualTo(1);
        assertThat(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM order_item", Integer.class)).isEqualTo(1);
        assertThat(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM order_status_history", Integer.class)).isEqualTo(1);
        assertThat(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM order_idempotency", Integer.class)).isEqualTo(1);
        assertThat(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM saga_state", Integer.class)).isEqualTo(1);
        assertThat(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM outbox_event", Integer.class)).isEqualTo(2);
    }

    @Test
    void rollsBackAllTablesAtomicallyWhenPersistenceFailsAndExposesMetrics() throws Exception {
        UUID productId = UUID.randomUUID();
        stubCatalogProduct(productId, "SKU-RB", "Rollback Widget", 4200L, "USD", "ACTIVE");

        // Inject PostgreSQL trigger failure on outbox_event INSERT to verify full 5-table rollback
        jdbcTemplate.execute("""
                CREATE OR REPLACE FUNCTION fail_outbox_insert() RETURNS trigger AS $$
                BEGIN
                    RAISE EXCEPTION 'Simulated outbox write failure';
                END;
                $$ LANGUAGE plpgsql;
                """);
        jdbcTemplate.execute("""
                CREATE TRIGGER trg_fail_outbox_insert
                BEFORE INSERT ON outbox_event
                FOR EACH ROW EXECUTE FUNCTION fail_outbox_insert();
                """);

        ResponseEntity<String> failed = postOrder("user-rb", "idem-rb-1",
                new CreateOrderRequest("USD", List.of(new CreateOrderItemRequest(productId, 1, 4200L))));
        assertThat(failed.getStatusCode().is5xxServerError()).isTrue();

        // All 5 tables must be completely empty after rollback
        assertThat(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM orders", Integer.class)).isZero();
        assertThat(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM order_item", Integer.class)).isZero();
        assertThat(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM order_status_history", Integer.class)).isZero();
        assertThat(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM order_idempotency", Integer.class)).isZero();
        assertThat(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM saga_state", Integer.class)).isZero();
        assertThat(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM outbox_event", Integer.class)).isZero();

        // Verify Actuator health & Prometheus metrics
        ResponseEntity<String> health = restTemplate.getForEntity("/actuator/health", String.class);
        assertThat(health.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(objectMapper.readTree(health.getBody()).path("status").asText()).isEqualTo("UP");

        ResponseEntity<String> prom = restTemplate.getForEntity("/actuator/prometheus", String.class);
        assertThat(prom.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(prom.getBody()).contains("order_operations_total");
        assertThat(prom.getBody()).contains("order_operation_duration_seconds");
    }

    private void stubCatalogProduct(UUID id, String sku, String name, long priceCents, String currency, String status) {
        String json = String.format(
                """
                {
                  "id": "%s",
                  "sku": "%s",
                  "name": "%s",
                  "description": "Test description",
                  "priceCents": %d,
                  "currency": "%s",
                  "categoryId": "%s",
                  "status": "%s",
                  "version": 1
                }
                """,
                id, sku, name, priceCents, currency, UUID.randomUUID(), status
        );
        catalogWireMock.stubFor(get(urlEqualTo("/products/" + id))
                .willReturn(aResponse()
                        .withStatus(200)
                        .withHeader("Content-Type", MediaType.APPLICATION_JSON_VALUE)
                        .withBody(json)));
    }

    private ResponseEntity<String> postOrder(String userId, String idempotencyKey, CreateOrderRequest request) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set(OrderController.USER_ID_HEADER, userId);
        headers.set(OrderController.IDEMPOTENCY_KEY_HEADER, idempotencyKey);
        return restTemplate.exchange(
                "/orders",
                HttpMethod.POST,
                new HttpEntity<>(request, headers),
                String.class
        );
    }

    private ResponseEntity<String> getOrder(String userId, UUID orderId) {
        HttpHeaders headers = new HttpHeaders();
        headers.set(OrderController.USER_ID_HEADER, userId);
        return restTemplate.exchange(
                "/orders/" + orderId,
                HttpMethod.GET,
                new HttpEntity<>(headers),
                String.class
        );
    }

    private ResponseEntity<String> listOrders(String userId, int page, int size) {
        HttpHeaders headers = new HttpHeaders();
        headers.set(OrderController.USER_ID_HEADER, userId);
        return restTemplate.exchange(
                "/orders?page=" + page + "&size=" + size,
                HttpMethod.GET,
                new HttpEntity<>(headers),
                String.class
        );
    }

    private void cleanTables() {
        jdbcTemplate.execute("DELETE FROM outbox_event");
        jdbcTemplate.execute("DELETE FROM saga_inbox");
        jdbcTemplate.execute("DELETE FROM saga_state");
        jdbcTemplate.execute("DELETE FROM order_idempotency");
        jdbcTemplate.execute("DELETE FROM order_status_history");
        jdbcTemplate.execute("DELETE FROM order_item");
        jdbcTemplate.execute("DELETE FROM orders");
    }
}
