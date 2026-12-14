package com.flashcart.inventory;

import com.flashcart.inventory.api.dto.ReserveItemRequest;
import com.flashcart.inventory.api.dto.ReserveRequest;
import com.flashcart.inventory.api.error.InventoryException;
import com.flashcart.inventory.service.InventoryService;
import com.flashcart.inventory.service.InventoryService.ReserveOutcome;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.JdbcTemplate;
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
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {
                "spring.datasource.hikari.maximum-pool-size=20",
                "spring.datasource.hikari.connection-timeout=30000",
                "flashcart.inventory.saga.enabled=false",
                "flashcart.inventory.expiry.enabled=false",
                "flashcart.outbox.relay.enabled=false",
                "flashcart.outbox.topic.auto-create=false"
        }
)
@Testcontainers
class InventoryConcurrencyIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16.16-alpine");

    @Autowired
    private InventoryService inventoryService;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @BeforeEach
    @AfterEach
    void cleanTables() {
        jdbcTemplate.execute("DELETE FROM reservation");
        jdbcTemplate.execute("DELETE FROM reservation_order");
        jdbcTemplate.execute("DELETE FROM stock_item");
    }

    @Test
    void lastItemContention_repeated20Times_allowsExactlyOneWinnerEachTime() throws Exception {
        final int iterations = 20;
        final int concurrentOrders = 200;

        for (int iter = 0; iter < iterations; iter++) {
            String sku = "LAST-ITEM-" + iter;
            inventoryService.upsertStock(sku, 1);

            AtomicInteger succeeded = new AtomicInteger();
            AtomicInteger outOfStock = new AtomicInteger();
            AtomicInteger unexpectedErrors = new AtomicInteger();
            List<String> errorSamples = new ArrayList<>();

            CountDownLatch ready = new CountDownLatch(concurrentOrders);
            CountDownLatch start = new CountDownLatch(1);

            try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
                List<Future<?>> futures = new ArrayList<>(concurrentOrders);
                for (int i = 0; i < concurrentOrders; i++) {
                    final UUID orderId = UUID.randomUUID();
                    final String idemKey = "last-item-" + iter + "-" + i;
                    futures.add(executor.submit(() -> {
                        ready.countDown();
                        if (!start.await(15, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("Start gate timed out");
                        }
                        try {
                            ReserveOutcome outcome = inventoryService.reserve(
                                    new ReserveRequest(orderId, List.of(new ReserveItemRequest(sku, 1))),
                                    idemKey
                            );
                            if (!outcome.replayed()) {
                                succeeded.incrementAndGet();
                            } else {
                                unexpectedErrors.incrementAndGet();
                            }
                        } catch (InventoryException ex) {
                            if ("OUT_OF_STOCK".equals(ex.getErrorCode()) && sku.equals(ex.getSku())) {
                                outOfStock.incrementAndGet();
                            } else {
                                unexpectedErrors.incrementAndGet();
                                synchronized (errorSamples) {
                                    if (errorSamples.size() < 5) {
                                        errorSamples.add(ex.getErrorCode() + ": " + ex.getMessage());
                                    }
                                }
                            }
                        } catch (Throwable t) {
                            unexpectedErrors.incrementAndGet();
                            synchronized (errorSamples) {
                                if (errorSamples.size() < 5) {
                                    errorSamples.add(t.getClass().getSimpleName() + ": " + t.getMessage());
                                }
                            }
                        }
                        return null;
                    }));
                }

                assertThat(ready.await(15, TimeUnit.SECONDS))
                        .as("All %d virtual threads ready on iteration %d", concurrentOrders, iter)
                        .isTrue();
                start.countDown();

                for (Future<?> future : futures) {
                    future.get(30, TimeUnit.SECONDS);
                }
            }

            assertThat(unexpectedErrors.get())
                    .as("Unexpected errors on iteration %d: %s", iter, errorSamples)
                    .isZero();
            assertThat(succeeded.get())
                    .as("Exact 1 winner on iteration %d", iter)
                    .isEqualTo(1);
            assertThat(outOfStock.get())
                    .as("Exact 199 OUT_OF_STOCK on iteration %d", iter)
                    .isEqualTo(concurrentOrders - 1);

            assertConservationInvariants(sku, 1, 1, 1);
        }
    }

    @Test
    void flashSaleBurst_stock50_500ConcurrentUniqueOrders_allowsExactly50Successes() throws Exception {
        final String sku = "FLASH-SALE-50";
        final int initialStock = 50;
        final int concurrentOrders = 500;
        inventoryService.upsertStock(sku, initialStock);

        AtomicInteger succeeded = new AtomicInteger();
        AtomicInteger outOfStock = new AtomicInteger();
        AtomicInteger unexpectedErrors = new AtomicInteger();
        List<String> errorSamples = new ArrayList<>();

        CountDownLatch ready = new CountDownLatch(concurrentOrders);
        CountDownLatch start = new CountDownLatch(1);

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>(concurrentOrders);
            for (int i = 0; i < concurrentOrders; i++) {
                final UUID orderId = UUID.randomUUID();
                final String idemKey = "flash-50-" + i;
                futures.add(executor.submit(() -> {
                    ready.countDown();
                    if (!start.await(15, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("Start gate timed out");
                    }
                    try {
                        ReserveOutcome outcome = inventoryService.reserve(
                                new ReserveRequest(orderId, List.of(new ReserveItemRequest(sku, 1))),
                                idemKey
                        );
                        if (!outcome.replayed()) {
                            succeeded.incrementAndGet();
                        } else {
                            unexpectedErrors.incrementAndGet();
                        }
                    } catch (InventoryException ex) {
                        if ("OUT_OF_STOCK".equals(ex.getErrorCode()) && sku.equals(ex.getSku())) {
                            outOfStock.incrementAndGet();
                        } else {
                            unexpectedErrors.incrementAndGet();
                            synchronized (errorSamples) {
                                if (errorSamples.size() < 5) {
                                    errorSamples.add(ex.getErrorCode() + ": " + ex.getMessage());
                                }
                            }
                        }
                    } catch (Throwable t) {
                        unexpectedErrors.incrementAndGet();
                        synchronized (errorSamples) {
                            if (errorSamples.size() < 5) {
                                errorSamples.add(t.getClass().getSimpleName() + ": " + t.getMessage());
                            }
                        }
                    }
                    return null;
                }));
            }

            assertThat(ready.await(15, TimeUnit.SECONDS)).isTrue();
            start.countDown();

            for (Future<?> future : futures) {
                future.get(45, TimeUnit.SECONDS);
            }
        }

        assertThat(unexpectedErrors.get())
                .as("Unexpected errors: %s", errorSamples)
                .isZero();
        assertThat(succeeded.get()).isEqualTo(initialStock);
        assertThat(outOfStock.get()).isEqualTo(concurrentOrders - initialStock);

        assertConservationInvariants(sku, initialStock, initialStock, initialStock);
    }

    @Test
    void concurrentRetriesForSingleOrder_reservesStockOnlyOnce() throws Exception {
        final String sku = "RETRY-SINGLE-ORDER";
        final int initialStock = 20;
        final int quantity = 3;
        final int concurrentRetries = 50;
        inventoryService.upsertStock(sku, initialStock);

        final UUID orderId = UUID.randomUUID();
        final String idemKey = "idem-single-order-retry";

        AtomicInteger created = new AtomicInteger();
        AtomicInteger replayed = new AtomicInteger();
        AtomicInteger unexpectedErrors = new AtomicInteger();
        List<String> errorSamples = new ArrayList<>();

        CountDownLatch ready = new CountDownLatch(concurrentRetries);
        CountDownLatch start = new CountDownLatch(1);

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>(concurrentRetries);
            for (int i = 0; i < concurrentRetries; i++) {
                futures.add(executor.submit(() -> {
                    ready.countDown();
                    if (!start.await(15, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("Start gate timed out");
                    }
                    try {
                        ReserveOutcome outcome = inventoryService.reserve(
                                new ReserveRequest(orderId, List.of(new ReserveItemRequest(sku, quantity))),
                                idemKey
                        );
                        assertThat(outcome.response().orderId()).isEqualTo(orderId);
                        assertThat(outcome.response().items()).hasSize(1);
                        assertThat(outcome.response().items().getFirst().quantity()).isEqualTo(quantity);
                        if (outcome.replayed()) {
                            replayed.incrementAndGet();
                        } else {
                            created.incrementAndGet();
                        }
                    } catch (Throwable t) {
                        unexpectedErrors.incrementAndGet();
                        synchronized (errorSamples) {
                            if (errorSamples.size() < 5) {
                                errorSamples.add(t.getClass().getSimpleName() + ": " + t.getMessage());
                            }
                        }
                    }
                    return null;
                }));
            }

            assertThat(ready.await(15, TimeUnit.SECONDS)).isTrue();
            start.countDown();

            for (Future<?> future : futures) {
                future.get(30, TimeUnit.SECONDS);
            }
        }

        assertThat(unexpectedErrors.get())
                .as("Unexpected errors: %s", errorSamples)
                .isZero();
        assertThat(created.get()).isEqualTo(1);
        assertThat(replayed.get()).isEqualTo(concurrentRetries - 1);

        assertConservationInvariants(sku, initialStock, quantity, 1);
    }

    private void assertConservationInvariants(
            String sku,
            int expectedOnHand,
            int expectedReserved,
            int expectedHeldCount
    ) {
        StockSnapshot stock = jdbcTemplate.queryForObject(
                "SELECT on_hand, reserved FROM stock_item WHERE sku = ?",
                (rs, rowNum) -> new StockSnapshot(rs.getInt("on_hand"), rs.getInt("reserved")),
                sku
        );
        assertThat(stock).isNotNull();
        assertThat(stock.onHand()).isEqualTo(expectedOnHand);
        assertThat(stock.reserved()).isEqualTo(expectedReserved);
        assertThat(stock.reserved()).isGreaterThanOrEqualTo(0);
        assertThat(stock.onHand() - stock.reserved())
                .as("Non-negative available stock for %s", sku)
                .isGreaterThanOrEqualTo(0);

        Integer heldCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM reservation WHERE sku = ? AND status = 'HELD'",
                Integer.class,
                sku
        );
        Integer heldSum = jdbcTemplate.queryForObject(
                "SELECT COALESCE(SUM(quantity), 0) FROM reservation WHERE sku = ? AND status = 'HELD'",
                Integer.class,
                sku
        );

        assertThat(heldCount).isEqualTo(expectedHeldCount);
        assertThat(heldSum)
                .as("SUM(HELD quantity) must equal stock_item.reserved for %s", sku)
                .isEqualTo(stock.reserved());
    }

    private record StockSnapshot(int onHand, int reserved) {
    }
}
