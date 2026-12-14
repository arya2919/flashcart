package com.flashcart.inventory;

import com.flashcart.inventory.api.dto.ReserveItemRequest;
import com.flashcart.inventory.api.dto.ReserveRequest;
import com.flashcart.inventory.api.dto.StockItemResponse;
import com.flashcart.inventory.api.error.InventoryException;
import com.flashcart.inventory.domain.ReservationStatus;
import com.flashcart.inventory.metrics.InventoryMetrics;
import com.flashcart.inventory.service.InventoryService;
import com.flashcart.inventory.service.ReservationExpiryService;
import com.flashcart.inventory.service.ReservationExpiryService.BatchResult;
import com.flashcart.inventory.service.ReservationExpiryService.SweepSummary;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.Timestamp;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "flashcart.inventory.saga.enabled=false",
                "flashcart.inventory.expiry.enabled=false",
                "flashcart.inventory.expiry.batch-size=2",
                "flashcart.inventory.expiry.max-batches-per-run=20",
                "flashcart.outbox.relay.enabled=false",
                "flashcart.outbox.topic.auto-create=false",
                "spring.datasource.hikari.maximum-pool-size=20",
                "spring.datasource.hikari.connection-timeout=30000"
        }
)
@AutoConfigureObservability
@Import(ReservationExpiryIntegrationTest.ClockTestConfig.class)
@Testcontainers
class ReservationExpiryIntegrationTest {

    private static final Instant BASE_TIME = Instant.parse("2026-12-11T10:00:00Z");

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16.16-alpine");

    @Autowired
    private InventoryService inventoryService;

    @Autowired
    private ReservationExpiryService expiryService;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private MeterRegistry meterRegistry;

    @Autowired
    private MutableClock testClock;

    @Autowired
    private TestRestTemplate restTemplate;

    @BeforeEach
    void setUp() {
        testClock.setInstant(BASE_TIME);
        cleanTables();
    }

    @AfterEach
    void tearDown() {
        jdbcTemplate.execute("DROP TRIGGER IF EXISTS trg_fail_stock_release ON stock_item");
        jdbcTemplate.execute("DROP FUNCTION IF EXISTS fail_stock_release()");
        cleanTables();
    }

    @Test
    void expiryBoundary_14m59sRemainsHeld_15m00sExpiresAndRepeatedSweepIsIdempotent() {
        inventoryService.upsertStock("EXP-A", 10);
        inventoryService.upsertStock("EXP-B", 10);
        double beforeMetric = expiredMetricCount();

        UUID orderId = UUID.randomUUID();
        inventoryService.reserve(
                new ReserveRequest(orderId, List.of(
                        new ReserveItemRequest("EXP-A", 3),
                        new ReserveItemRequest("EXP-B", 2)
                )),
                "idem-exp-boundary"
        );

        // 14m59s: not yet expired
        testClock.advance(Duration.ofMinutes(14).plusSeconds(59));
        SweepSummary beforeBoundary = expiryService.expireDueReservations();
        assertThat(beforeBoundary.ordersExpired()).isZero();
        assertThat(beforeBoundary.reservationsExpired()).isZero();
        assertThat(expiredMetricCount()).isEqualTo(beforeMetric);
        assertStock("EXP-A", 10, 3, 7);
        assertStock("EXP-B", 10, 2, 8);

        // Exact 15m00s boundary: expires atomically and restores stock
        testClock.advance(Duration.ofSeconds(1));
        SweepSummary atBoundary = expiryService.expireDueReservations();
        assertThat(atBoundary.ordersExpired()).isEqualTo(1);
        assertThat(atBoundary.reservationsExpired()).isEqualTo(2);
        assertThat(expiredMetricCount()).isEqualTo(beforeMetric + 2.0);
        assertStock("EXP-A", 10, 0, 10);
        assertStock("EXP-B", 10, 0, 10);

        List<String> statuses = jdbcTemplate.queryForList(
                "SELECT status FROM reservation WHERE order_id = ?", String.class, orderId);
        assertThat(statuses).containsExactly("EXPIRED", "EXPIRED");

        // Confirm after expiry is rejected with 409 RESERVATION_EXPIRED
        assertThatThrownBy(() -> inventoryService.confirm(orderId))
                .isInstanceOf(InventoryException.class)
                .satisfies(ex -> {
                    InventoryException ie = (InventoryException) ex;
                    assertThat(ie.getStatus()).isEqualTo(HttpStatus.CONFLICT);
                    assertThat(ie.getErrorCode()).isEqualTo("RESERVATION_EXPIRED");
                });

        // Repeated execution is a no-op (no double release, no extra metric increment)
        SweepSummary repeated = expiryService.expireDueReservations();
        assertThat(repeated.ordersExpired()).isZero();
        assertThat(repeated.reservationsExpired()).isZero();
        assertThat(expiredMetricCount()).isEqualTo(beforeMetric + 2.0);
        assertStock("EXP-A", 10, 0, 10);
        assertStock("EXP-B", 10, 0, 10);

        // Prometheus endpoint exposes inventory_reservations_expired_total
        ResponseEntity<String> prom = restTemplate.getForEntity("/actuator/prometheus", String.class);
        assertThat(prom.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(prom.getBody()).contains("inventory_reservations_expired_total");
    }

    @Test
    void preventsPartialOrderExpiry_andDrainsMultiItemOrdersAcrossBoundedBatches() {
        inventoryService.upsertStock("BATCH-A", 20);
        inventoryService.upsertStock("BATCH-B", 20);
        double beforeMetric = expiredMetricCount();

        List<UUID> orderIds = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            UUID orderId = UUID.randomUUID();
            orderIds.add(orderId);
            inventoryService.reserve(
                    new ReserveRequest(orderId, List.of(
                            new ReserveItemRequest("BATCH-A", 1),
                            new ReserveItemRequest("BATCH-B", 2)
                    )),
                    "idem-batch-" + i
            );
        }

        // Advance past 15m TTL
        testClock.advance(Duration.ofMinutes(16));

        // Simulate skewed row expires_at on order #0: one item still in the future -> must NOT partially expire
        UUID skewedOrderId = orderIds.getFirst();
        jdbcTemplate.update(
                "UPDATE reservation SET expires_at = ? WHERE order_id = ? AND sku = 'BATCH-B'",
                Timestamp.from(testClock.instant().plusSeconds(120)),
                skewedOrderId
        );

        // Single batch of 1 order (order-level atomicity) on the remaining 4 fully due orders
        BatchResult oneOrderBatch = expiryService.expireNextBatch(1);
        assertThat(oneOrderBatch.ordersClaimed()).isEqualTo(1);
        if (oneOrderBatch.ordersExpired() == 1) {
            assertThat(oneOrderBatch.reservationsExpired()).isEqualTo(2);
        }

        // Drain all remaining fully due orders with configured batchSize=2
        expiryService.expireDueReservations();

        // Skewed order must remain completely HELD (zero partial expiry!)
        List<String> skewedStatuses = jdbcTemplate.queryForList(
                "SELECT status FROM reservation WHERE order_id = ? ORDER BY sku ASC",
                String.class, skewedOrderId
        );
        assertThat(skewedStatuses).containsExactly("HELD", "HELD");

        // The 4 fully due orders must be completely EXPIRED (8 reservations)
        Integer expiredCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM reservation WHERE status = 'EXPIRED'", Integer.class);
        assertThat(expiredCount).isEqualTo(8);
        assertThat(expiredMetricCount()).isEqualTo(beforeMetric + 8.0);
        assertStock("BATCH-A", 20, 1, 19);
        assertStock("BATCH-B", 20, 2, 18);
    }

    @Test
    void concurrentWorkers_expireAllDueOrdersExactlyOnceWithoutDoubleRelease() throws Exception {
        final String sku = "WORKER-SKU";
        final int orderCount = 30;
        final int workerCount = 8;
        inventoryService.upsertStock(sku, 50);
        double beforeMetric = expiredMetricCount();

        for (int i = 0; i < orderCount; i++) {
            inventoryService.reserve(
                    new ReserveRequest(UUID.randomUUID(), List.of(new ReserveItemRequest(sku, 1))),
                    "idem-worker-" + i
            );
        }
        assertStock(sku, 50, orderCount, 50 - orderCount);

        testClock.advance(Duration.ofMinutes(16));

        CountDownLatch ready = new CountDownLatch(workerCount);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger totalOrdersExpired = new AtomicInteger();
        AtomicInteger totalReservationsExpired = new AtomicInteger();

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>(workerCount);
            for (int w = 0; w < workerCount; w++) {
                futures.add(executor.submit(() -> {
                    ready.countDown();
                    if (!start.await(10, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("Start gate timed out");
                    }
                    while (true) {
                        BatchResult batch = expiryService.expireNextBatch(4);
                        totalOrdersExpired.addAndGet(batch.ordersExpired());
                        totalReservationsExpired.addAndGet(batch.reservationsExpired());
                        if (batch.ordersClaimed() == 0) {
                            break;
                        }
                    }
                    return null;
                }));
            }

            assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
            start.countDown();
            for (Future<?> f : futures) {
                f.get(30, TimeUnit.SECONDS);
            }
        }

        assertThat(totalOrdersExpired.get()).isEqualTo(orderCount);
        assertThat(totalReservationsExpired.get()).isEqualTo(orderCount);
        assertThat(expiredMetricCount()).isEqualTo(beforeMetric + orderCount);
        assertStock(sku, 50, 0, 50);
        assertConservation(sku);
    }

    @Test
    void confirmVersusExpiryRace_neverConfirmsExpiredAndPreservesExactStockAccounting() throws Exception {
        final String sku = "RACE-CONFIRM";
        final int iterations = 20;
        inventoryService.upsertStock(sku, 50);
        double beforeMetric = expiredMetricCount();

        int confirmSucceeded = 0;
        int confirmExpiredRejected = 0;

        for (int i = 0; i < iterations; i++) {
            testClock.setInstant(BASE_TIME.plus(Duration.ofHours(i)));
            UUID orderId = UUID.randomUUID();
            inventoryService.reserve(
                    new ReserveRequest(orderId, List.of(new ReserveItemRequest(sku, 1))),
                    "idem-race-confirm-" + i
            );

            // Advance to exact expiry boundary so confirm and expiry race in independent transactions
            testClock.advance(Duration.ofMinutes(15));

            CountDownLatch ready = new CountDownLatch(2);
            CountDownLatch start = new CountDownLatch(1);
            AtomicReference<String> confirmOutcome = new AtomicReference<>();

            try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
                Future<?> confirmFuture = executor.submit(() -> {
                    ready.countDown();
                    start.await(10, TimeUnit.SECONDS);
                    try {
                        inventoryService.confirm(orderId);
                        confirmOutcome.set("CONFIRMED");
                    } catch (InventoryException ex) {
                        confirmOutcome.set(ex.getErrorCode());
                    }
                    return null;
                });

                Future<?> expireFuture = executor.submit(() -> {
                    ready.countDown();
                    start.await(10, TimeUnit.SECONDS);
                    expiryService.expireDueReservations();
                    return null;
                });

                assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
                start.countDown();
                confirmFuture.get(15, TimeUnit.SECONDS);
                expireFuture.get(15, TimeUnit.SECONDS);
            }

            if ("CONFIRMED".equals(confirmOutcome.get())) {
                confirmSucceeded++;
            } else {
                assertThat(confirmOutcome.get()).isEqualTo("RESERVATION_EXPIRED");
                confirmExpiredRejected++;
            }

            // Ensure any order whose confirm failed before sweep is swept cleanly
            expiryService.expireDueReservations();
            String status = jdbcTemplate.queryForObject(
                    "SELECT status FROM reservation WHERE order_id = ?", String.class, orderId);
            assertThat(status).isEqualTo(ReservationStatus.EXPIRED.name());
        }

        // At t >= expires_at, confirm MUST NEVER succeed
        assertThat(confirmSucceeded).isZero();
        assertThat(confirmExpiredRejected).isEqualTo(iterations);
        assertThat(expiredMetricCount()).isEqualTo(beforeMetric + iterations);
        assertStock(sku, 50, 0, 50);
        assertConservation(sku);
    }

    @Test
    void releaseVersusExpiryRace_returnsStockExactlyOnceWithZeroDoubleRelease() throws Exception {
        final String sku = "RACE-RELEASE";
        final int iterations = 20;
        inventoryService.upsertStock(sku, 50);
        double beforeMetric = expiredMetricCount();
        int totalExpiredBySweeper = 0;

        for (int i = 0; i < iterations; i++) {
            testClock.setInstant(BASE_TIME.plus(Duration.ofHours(i)));
            UUID orderId = UUID.randomUUID();
            inventoryService.reserve(
                    new ReserveRequest(orderId, List.of(new ReserveItemRequest(sku, 2))),
                    "idem-race-rel-" + i
            );
            testClock.advance(Duration.ofMinutes(16));

            CountDownLatch ready = new CountDownLatch(2);
            CountDownLatch start = new CountDownLatch(1);
            AtomicInteger expiredThisIter = new AtomicInteger();

            try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
                Future<?> releaseFuture = executor.submit(() -> {
                    ready.countDown();
                    start.await(10, TimeUnit.SECONDS);
                    inventoryService.release(orderId);
                    return null;
                });

                Future<?> expireFuture = executor.submit(() -> {
                    ready.countDown();
                    start.await(10, TimeUnit.SECONDS);
                    SweepSummary summary = expiryService.expireDueReservations();
                    expiredThisIter.set(summary.reservationsExpired());
                    return null;
                });

                assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
                start.countDown();
                releaseFuture.get(15, TimeUnit.SECONDS);
                expireFuture.get(15, TimeUnit.SECONDS);
            }

            totalExpiredBySweeper += expiredThisIter.get();
            String status = jdbcTemplate.queryForObject(
                    "SELECT status FROM reservation WHERE order_id = ?", String.class, orderId);
            assertThat(status).isIn(ReservationStatus.RELEASED.name(), ReservationStatus.EXPIRED.name());
            assertStock(sku, 50, 0, 50);
        }

        assertThat(expiredMetricCount()).isEqualTo(beforeMetric + totalExpiredBySweeper);
        assertStock(sku, 50, 0, 50);
        assertConservation(sku);
    }

    @Test
    void rollbackPreventsMetricIncrement_andSubsequentRunRecoversCleanly() {
        final String sku = "ROLLBACK-SKU";
        inventoryService.upsertStock(sku, 10);
        double beforeMetric = expiredMetricCount();

        UUID orderId = UUID.randomUUID();
        inventoryService.reserve(
                new ReserveRequest(orderId, List.of(new ReserveItemRequest(sku, 3))),
                "idem-rollback-expiry"
        );
        testClock.advance(Duration.ofMinutes(16));

        // Inject a real PostgreSQL failure on stock_item UPDATE to force transaction rollback
        jdbcTemplate.execute("""
                CREATE OR REPLACE FUNCTION fail_stock_release() RETURNS trigger AS $$
                BEGIN
                    IF NEW.sku = 'ROLLBACK-SKU' THEN
                        RAISE EXCEPTION 'Simulated DB failure during stock release';
                    END IF;
                    RETURN NEW;
                END;
                $$ LANGUAGE plpgsql;
                """);
        jdbcTemplate.execute("""
                CREATE TRIGGER trg_fail_stock_release
                BEFORE UPDATE ON stock_item
                FOR EACH ROW EXECUTE FUNCTION fail_stock_release();
                """);

        assertThatThrownBy(() -> expiryService.expireNextBatch(10))
                .isInstanceOf(DataAccessException.class);

        // Reservation must remain HELD, stock unchanged, and metric NOT incremented!
        String statusAfterRollback = jdbcTemplate.queryForObject(
                "SELECT status FROM reservation WHERE order_id = ?", String.class, orderId);
        assertThat(statusAfterRollback).isEqualTo(ReservationStatus.HELD.name());
        assertStock(sku, 10, 3, 7);
        assertThat(expiredMetricCount()).isEqualTo(beforeMetric);

        // Remove fault (simulating recovery / restart) -> next sweep expires cleanly
        jdbcTemplate.execute("DROP TRIGGER trg_fail_stock_release ON stock_item");
        jdbcTemplate.execute("DROP FUNCTION fail_stock_release()");

        SweepSummary recovered = expiryService.expireDueReservations();
        assertThat(recovered.ordersExpired()).isEqualTo(1);
        assertThat(recovered.reservationsExpired()).isEqualTo(1);
        assertThat(expiredMetricCount()).isEqualTo(beforeMetric + 1.0);
        assertStock(sku, 10, 0, 10);
        assertConservation(sku);
    }

    private double expiredMetricCount() {
        Counter counter = meterRegistry.find(InventoryMetrics.METRIC_RESERVATIONS_EXPIRED).counter();
        return counter != null ? counter.count() : 0.0;
    }

    private void assertStock(String sku, int expectedOnHand, int expectedReserved, int expectedAvailable) {
        StockItemResponse stock = inventoryService.getStock(sku);
        assertThat(stock.onHand()).isEqualTo(expectedOnHand);
        assertThat(stock.reserved()).isEqualTo(expectedReserved);
        assertThat(stock.available()).isEqualTo(expectedAvailable);
    }

    private void assertConservation(String sku) {
        Integer reserved = jdbcTemplate.queryForObject(
                "SELECT reserved FROM stock_item WHERE sku = ?", Integer.class, sku);
        Integer heldSum = jdbcTemplate.queryForObject(
                "SELECT COALESCE(SUM(quantity), 0) FROM reservation WHERE sku = ? AND status = 'HELD'",
                Integer.class, sku);
        assertThat(heldSum).isEqualTo(reserved);
    }

    private void cleanTables() {
        jdbcTemplate.execute("DELETE FROM outbox_event");
        jdbcTemplate.execute("DELETE FROM processed_message");
        jdbcTemplate.execute("DELETE FROM reservation");
        jdbcTemplate.execute("DELETE FROM reservation_order");
        jdbcTemplate.execute("DELETE FROM stock_item");
    }

    @TestConfiguration
    static class ClockTestConfig {
        @Bean
        @Primary
        MutableClock mutableClock() {
            return new MutableClock(BASE_TIME);
        }
    }

    static final class MutableClock extends Clock {
        private final AtomicReference<Instant> current;

        MutableClock(Instant initial) {
            this.current = new AtomicReference<>(initial);
        }

        void setInstant(Instant instant) {
            current.set(instant);
        }

        void advance(Duration duration) {
            current.updateAndGet(t -> t.plus(duration));
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return current.get();
        }
    }
}
