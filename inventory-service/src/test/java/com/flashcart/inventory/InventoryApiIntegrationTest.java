package com.flashcart.inventory;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.inventory.api.controller.InventoryController;
import com.flashcart.inventory.api.dto.ReserveItemRequest;
import com.flashcart.inventory.api.dto.ReserveRequest;
import com.flashcart.inventory.api.dto.UpsertStockRequest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "flashcart.inventory.saga.enabled=false",
                "flashcart.inventory.expiry.enabled=false",
                "flashcart.outbox.relay.enabled=false",
                "flashcart.outbox.topic.auto-create=false"
        }
)
@AutoConfigureObservability
@Testcontainers
class InventoryApiIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16.16-alpine");

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    @BeforeEach
    void cleanTables() {
        jdbcTemplate.execute("DELETE FROM reservation");
        jdbcTemplate.execute("DELETE FROM reservation_order");
        jdbcTemplate.execute("DELETE FROM stock_item");
    }

    @Test
    void enforcesDatabaseCheckAndUniqueConstraintsDirectlyInPostgres() {
        provisionStock("CHK-1", 5);

        // reserved > on_hand violates chk_stock_item_reserved_lte_on_hand
        assertThatThrownBy(() -> jdbcTemplate.update(
                "UPDATE stock_item SET reserved = 6 WHERE sku = 'CHK-1'"))
                .isInstanceOf(DataIntegrityViolationException.class);

        // on_hand < 0 violates chk_stock_item_on_hand_non_negative
        assertThatThrownBy(() -> jdbcTemplate.update(
                "UPDATE stock_item SET on_hand = -1 WHERE sku = 'CHK-1'"))
                .isInstanceOf(DataIntegrityViolationException.class);

        // quantity <= 0 violates chk_reservation_quantity_positive
        Instant now = Instant.now();
        assertThatThrownBy(() -> jdbcTemplate.update(
                "INSERT INTO reservation (id, order_id, sku, quantity, status, expires_at, created_at, updated_at) "
                        + "VALUES (?, ?, 'CHK-1', 0, 'HELD', ?, ?, ?)",
                UUID.randomUUID(), UUID.randomUUID(), Timestamp.from(now.plusSeconds(60)), Timestamp.from(now), Timestamp.from(now)))
                .isInstanceOf(DataIntegrityViolationException.class);

        // duplicate (order_id, sku) violates uq_reservation_order_sku
        UUID orderId = UUID.randomUUID();
        jdbcTemplate.update(
                "INSERT INTO reservation (id, order_id, sku, quantity, status, expires_at, created_at, updated_at) "
                        + "VALUES (?, ?, 'CHK-1', 1, 'HELD', ?, ?, ?)",
                UUID.randomUUID(), orderId, Timestamp.from(now.plusSeconds(60)), Timestamp.from(now), Timestamp.from(now));
        assertThatThrownBy(() -> jdbcTemplate.update(
                "INSERT INTO reservation (id, order_id, sku, quantity, status, expires_at, created_at, updated_at) "
                        + "VALUES (?, ?, 'CHK-1', 1, 'HELD', ?, ?, ?)",
                UUID.randomUUID(), orderId, Timestamp.from(now.plusSeconds(60)), Timestamp.from(now), Timestamp.from(now)))
                .isInstanceOf(DataIntegrityViolationException.class);
    }

    @Test
    void handlesFullLifecycleStockAccountingAndIdempotentConfirmRelease() throws Exception {
        provisionStock("SKU-CONFIRM", 10);
        provisionStock("SKU-RELEASE", 10);

        // 1. Reserve & Confirm lifecycle: on_hand 10->10->7, reserved 0->3->0, available 10->7->7
        UUID confirmOrderId = UUID.randomUUID();
        ResponseEntity<String> reserve1 = reserve(confirmOrderId, "idem-confirm-1",
                List.of(new ReserveItemRequest("SKU-CONFIRM", 3)));
        assertThat(reserve1.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertStock("SKU-CONFIRM", 10, 3, 7);

        ResponseEntity<String> confirm1 = confirm(confirmOrderId);
        assertThat(confirm1.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(objectMapper.readTree(confirm1.getBody()).path("status").asText()).isEqualTo("CONFIRMED");
        assertStock("SKU-CONFIRM", 7, 0, 7);

        // Repeated confirm is idempotent (no double deduction)
        assertThat(confirm(confirmOrderId).getStatusCode()).isEqualTo(HttpStatus.OK);
        assertStock("SKU-CONFIRM", 7, 0, 7);

        // Releasing a CONFIRMED order is rejected with 409 RESERVATION_ALREADY_CONFIRMED
        ResponseEntity<String> illegalRelease = release(confirmOrderId);
        assertThat(illegalRelease.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(objectMapper.readTree(illegalRelease.getBody()).path("errorCode").asText())
                .isEqualTo("RESERVATION_ALREADY_CONFIRMED");

        // 2. Reserve & Release lifecycle: on_hand 10->10->10, reserved 0->4->0, available 10->6->10
        UUID releaseOrderId = UUID.randomUUID();
        assertThat(reserve(releaseOrderId, "idem-release-1",
                List.of(new ReserveItemRequest("SKU-RELEASE", 4))).getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertStock("SKU-RELEASE", 10, 4, 6);

        ResponseEntity<String> rel1 = release(releaseOrderId);
        assertThat(rel1.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(objectMapper.readTree(rel1.getBody()).path("status").asText()).isEqualTo("RELEASED");
        assertStock("SKU-RELEASE", 10, 0, 10);

        // Repeated release is idempotent (no negative reserved)
        assertThat(release(releaseOrderId).getStatusCode()).isEqualTo(HttpStatus.OK);
        assertStock("SKU-RELEASE", 10, 0, 10);

        // Confirming a RELEASED order is rejected with 409 RESERVATION_ALREADY_RELEASED
        ResponseEntity<String> illegalConfirm = confirm(releaseOrderId);
        assertThat(illegalConfirm.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(objectMapper.readTree(illegalConfirm.getBody()).path("errorCode").asText())
                .isEqualTo("RESERVATION_ALREADY_RELEASED");
    }

    @Test
    void rollsBackEntireMultiItemTransactionWhenAnySkuIsOutOfStock() throws Exception {
        provisionStock("SKU-MULTI-A", 10);
        provisionStock("SKU-MULTI-B", 2);

        UUID orderId = UUID.randomUUID();
        ResponseEntity<String> resp = reserve(orderId, "idem-rollback-1", List.of(
                new ReserveItemRequest("SKU-MULTI-A", 3),
                new ReserveItemRequest("SKU-MULTI-B", 5)
        ));

        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        JsonNode problem = objectMapper.readTree(resp.getBody());
        assertThat(problem.path("errorCode").asText()).isEqualTo("OUT_OF_STOCK");
        assertThat(problem.path("sku").asText()).isEqualTo("SKU-MULTI-B");

        // SKU-MULTI-A must be completely rolled back (reserved == 0, no reservation rows, no reservation_order row)
        assertStock("SKU-MULTI-A", 10, 0, 10);
        assertStock("SKU-MULTI-B", 2, 0, 2);
        assertThat(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM reservation WHERE order_id = ?", Integer.class, orderId))
                .isZero();
        assertThat(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM reservation_order WHERE order_id = ?", Integer.class, orderId))
                .isZero();
    }

    @Test
    void protectsAgainstConcurrentDuplicateReservationsAndPayloadConflicts() throws Exception {
        provisionStock("SKU-IDEM", 20);
        UUID orderId = UUID.randomUUID();
        String idemKey = "idem-concurrent-order-1";

        int threads = 10;
        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<ResponseEntity<String>>> futures = new ArrayList<>(threads);

        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(() -> {
                ready.countDown();
                start.await(5, TimeUnit.SECONDS);
                return reserve(orderId, idemKey, List.of(new ReserveItemRequest("SKU-IDEM", 4)));
            }));
        }
        assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
        start.countDown();

        int createdCount = 0;
        int replayedCount = 0;
        for (Future<ResponseEntity<String>> f : futures) {
            ResponseEntity<String> r = f.get(10, TimeUnit.SECONDS);
            if (r.getStatusCode() == HttpStatus.CREATED) {
                createdCount++;
            } else if (r.getStatusCode() == HttpStatus.OK) {
                replayedCount++;
            }
        }
        pool.shutdownNow();

        assertThat(createdCount).isEqualTo(1);
        assertThat(replayedCount).isEqualTo(threads - 1);
        assertStock("SKU-IDEM", 20, 4, 16);

        // Same orderId/key with different payload -> 409 IDEMPOTENCY_CONFLICT
        ResponseEntity<String> conflict = reserve(orderId, idemKey, List.of(new ReserveItemRequest("SKU-IDEM", 5)));
        assertThat(conflict.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(objectMapper.readTree(conflict.getBody()).path("errorCode").asText())
                .isEqualTo("IDEMPOTENCY_CONFLICT");
    }

    @Test
    void preventsConfirmingExpiredReservationsAndAvoidsMultiSkuDeadlocks() throws Exception {
        provisionStock("SKU-EXP-1", 10);
        UUID expiredOrderId = UUID.randomUUID();
        assertThat(reserve(expiredOrderId, "idem-exp-1",
                List.of(new ReserveItemRequest("SKU-EXP-1", 2))).getStatusCode()).isEqualTo(HttpStatus.CREATED);

        // Backdate expires_at in DB to simulate elapsed 15-minute TTL before sweeper runs
        jdbcTemplate.update(
                "UPDATE reservation SET expires_at = ? WHERE order_id = ?",
                Timestamp.from(Instant.now().minusSeconds(30)),
                expiredOrderId
        );

        ResponseEntity<String> expiredConfirm = confirm(expiredOrderId);
        assertThat(expiredConfirm.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(objectMapper.readTree(expiredConfirm.getBody()).path("errorCode").asText())
                .isEqualTo("RESERVATION_EXPIRED");
        // Stock was NOT deducted
        assertStock("SKU-EXP-1", 10, 2, 8);

        // Multi-SKU deadlock resistance: 20 concurrent orders requesting [SKU-A, SKU-B] vs [SKU-B, SKU-A]
        provisionStock("SKU-DL-A", 50);
        provisionStock("SKU-DL-B", 50);
        int pairs = 20;
        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        CountDownLatch ready = new CountDownLatch(pairs);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<ResponseEntity<String>>> futures = new ArrayList<>(pairs);

        for (int i = 0; i < pairs; i++) {
            final boolean reverse = (i % 2 == 1);
            final UUID oid = UUID.randomUUID();
            final String key = "idem-dl-" + i;
            futures.add(pool.submit(() -> {
                ready.countDown();
                start.await(5, TimeUnit.SECONDS);
                List<ReserveItemRequest> items = reverse
                        ? List.of(new ReserveItemRequest("SKU-DL-B", 1), new ReserveItemRequest("SKU-DL-A", 1))
                        : List.of(new ReserveItemRequest("SKU-DL-A", 1), new ReserveItemRequest("SKU-DL-B", 1));
                return reserve(oid, key, items);
            }));
        }
        assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
        start.countDown();

        for (Future<ResponseEntity<String>> f : futures) {
            assertThat(f.get(15, TimeUnit.SECONDS).getStatusCode()).isEqualTo(HttpStatus.CREATED);
        }
        pool.shutdownNow();
        assertStock("SKU-DL-A", 50, 20, 30);
        assertStock("SKU-DL-B", 50, 20, 30);
    }

    @Test
    void exposesActuatorHealthAndPrometheusMetrics() throws Exception {
        provisionStock("SKU-METRIC", 5);
        reserve(UUID.randomUUID(), "idem-metric-1", List.of(new ReserveItemRequest("SKU-METRIC", 1)));

        ResponseEntity<String> health = restTemplate.getForEntity("/actuator/health", String.class);
        assertThat(health.getStatusCode()).isEqualTo(HttpStatus.OK);
        JsonNode healthJson = objectMapper.readTree(health.getBody());
        assertThat(healthJson.path("status").asText()).isEqualTo("UP");
        assertThat(healthJson.path("components").path("db").path("status").asText()).isEqualTo("UP");

        ResponseEntity<String> prom = restTemplate.getForEntity("/actuator/prometheus", String.class);
        assertThat(prom.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(prom.getBody()).contains("inventory_reservations_total");
        assertThat(prom.getBody()).contains("inventory_reservation_duration_seconds");
    }

    private void provisionStock(String sku, int onHand) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        ResponseEntity<String> resp = restTemplate.exchange(
                "/inventory/" + sku,
                HttpMethod.PUT,
                new HttpEntity<>(new UpsertStockRequest(onHand), headers),
                String.class
        );
        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.OK);
    }

    private ResponseEntity<String> reserve(UUID orderId, String idemKey, List<ReserveItemRequest> items) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set(InventoryController.IDEMPOTENCY_KEY_HEADER, idemKey);
        return restTemplate.exchange(
                "/inventory/reservations",
                HttpMethod.POST,
                new HttpEntity<>(new ReserveRequest(orderId, items), headers),
                String.class
        );
    }

    private ResponseEntity<String> confirm(UUID orderId) {
        return restTemplate.exchange(
                "/inventory/reservations/" + orderId + "/confirm",
                HttpMethod.POST,
                HttpEntity.EMPTY,
                String.class
        );
    }

    private ResponseEntity<String> release(UUID orderId) {
        return restTemplate.exchange(
                "/inventory/reservations/" + orderId,
                HttpMethod.DELETE,
                HttpEntity.EMPTY,
                String.class
        );
    }

    private void assertStock(String sku, int expectedOnHand, int expectedReserved, int expectedAvailable) throws Exception {
        ResponseEntity<String> resp = restTemplate.getForEntity("/inventory/" + sku, String.class);
        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.OK);
        JsonNode body = objectMapper.readTree(resp.getBody());
        assertThat(body.path("onHand").asInt()).isEqualTo(expectedOnHand);
        assertThat(body.path("reserved").asInt()).isEqualTo(expectedReserved);
        assertThat(body.path("available").asInt()).isEqualTo(expectedAvailable);
    }
}
