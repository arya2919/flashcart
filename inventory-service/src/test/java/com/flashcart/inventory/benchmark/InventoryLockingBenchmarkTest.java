package com.flashcart.inventory.benchmark;

import com.flashcart.inventory.api.dto.ReserveItemRequest;
import com.flashcart.inventory.api.dto.ReserveRequest;
import com.flashcart.inventory.api.error.InventoryException;
import com.flashcart.inventory.benchmark.TestLockingStrategies.OutcomeStatus;
import com.flashcart.inventory.benchmark.TestLockingStrategies.StrategyOutcome;
import com.flashcart.inventory.service.InventoryService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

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
class InventoryLockingBenchmarkTest {

    private static final Logger log = LoggerFactory.getLogger(InventoryLockingBenchmarkTest.class);

    private static final int WARMUP_STOCK = 20;
    private static final int WARMUP_ORDERS = 100;
    private static final int BENCH_STOCK = 50;
    private static final int BENCH_ORDERS = 500;

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16.16-alpine");

    @Autowired
    private InventoryService inventoryService;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private PlatformTransactionManager transactionManager;

    private TestLockingStrategies strategies;

    @BeforeEach
    void setUp() {
        strategies = new TestLockingStrategies(jdbcTemplate, transactionManager);
        cleanTables();
    }

    @AfterEach
    void tearDown() {
        cleanTables();
    }

    @Test
    void benchmarkAllThreeLockingStrategiesUnderEquivalentHotSkuContention() throws Exception {
        String pgVersion = jdbcTemplate.queryForObject("SHOW server_version", String.class);

        // Warm-up pass for every strategy (discarded from timing, validated for invariants)
        runWorkload("Conditional UPDATE (warmup)", WARMUP_STOCK, WARMUP_ORDERS, this::runConditionalUpdate, true);
        runWorkload("Pessimistic FOR UPDATE (warmup)", WARMUP_STOCK, WARMUP_ORDERS, strategies::reservePessimistic, true);
        runWorkload("Optimistic CAS (warmup)", WARMUP_STOCK, WARMUP_ORDERS, strategies::reserveOptimistic, false);

        // Timed measurement passes on identical 50-stock / 500-concurrent-orders hot-SKU workload
        BenchmarkReport conditional = runWorkload(
                "Conditional UPDATE (Production)", BENCH_STOCK, BENCH_ORDERS, this::runConditionalUpdate, true
        );
        BenchmarkReport pessimistic = runWorkload(
                "Pessimistic SELECT FOR UPDATE", BENCH_STOCK, BENCH_ORDERS, strategies::reservePessimistic, true
        );
        BenchmarkReport optimistic = runWorkload(
                "Optimistic @Version (max 10 retries)", BENCH_STOCK, BENCH_ORDERS, strategies::reserveOptimistic, false
        );

        StringBuilder report = new StringBuilder();
        report.append("\n================ INVENTORY LOCKING BENCHMARK ================\n");
        report.append(String.format(Locale.US,
                "Env: Java %s | OS %s (%s) | CPUs=%d | HikariPool=20 | PostgreSQL=%s%n",
                System.getProperty("java.version"),
                System.getProperty("os.name"),
                System.getProperty("os.arch"),
                Runtime.getRuntime().availableProcessors(),
                pgVersion
        ));
        report.append(String.format(Locale.US,
                "Workload: stock=%d, concurrentOrders=%d, virtualThreads=true, startGate=true%n",
                BENCH_STOCK, BENCH_ORDERS
        ));
        report.append(String.format(Locale.US,
                "%-36s | %7s | %8s | %6s | %6s | %6s | %6s | %6s | %4s | %4s | %7s | %7s | %3s%n",
                "Strategy", "WallMs", "Ops/s", "AvgMs", "p50Ms", "p95Ms", "p99Ms", "MaxMs",
                "Succ", "OOS", "Retries", "Exhaust", "Err"
        ));
        for (BenchmarkReport r : List.of(conditional, pessimistic, optimistic)) {
            report.append(String.format(Locale.US,
                    "%-36s | %7.1f | %8.1f | %6.2f | %6.2f | %6.2f | %6.2f | %6.2f | %4d | %4d | %7d | %7d | %3d%n",
                    r.name(), r.wallMs(), r.throughputOpsPerSec(),
                    r.avgMs(), r.p50Ms(), r.p95Ms(), r.p99Ms(), r.maxMs(),
                    r.succeeded(), r.outOfStock(), r.totalRetries(), r.retryExhausted(), r.errors()
            ));
        }
        report.append("=============================================================\n");
        log.info("{}", report);
    }

    private StrategyOutcome runConditionalUpdate(UUID orderId, String idempotencyKey, String sku, int quantity) {
        long startNanos = System.nanoTime();
        try {
            inventoryService.reserve(
                    new ReserveRequest(orderId, List.of(new ReserveItemRequest(sku, quantity))),
                    idempotencyKey
            );
            return new StrategyOutcome(OutcomeStatus.SUCCESS, 0, System.nanoTime() - startNanos, null);
        } catch (InventoryException ex) {
            if ("OUT_OF_STOCK".equals(ex.getErrorCode())) {
                return new StrategyOutcome(OutcomeStatus.OUT_OF_STOCK, 0, System.nanoTime() - startNanos, null);
            }
            return new StrategyOutcome(OutcomeStatus.ERROR, 0, System.nanoTime() - startNanos, ex.getErrorCode());
        } catch (Throwable t) {
            return new StrategyOutcome(
                    OutcomeStatus.ERROR, 0, System.nanoTime() - startNanos,
                    t.getClass().getSimpleName() + ": " + t.getMessage()
            );
        }
    }

    private BenchmarkReport runWorkload(
            String name,
            int initialStock,
            int concurrentOrders,
            ReserveFunction fn,
            boolean requireExactFullAllocation
    ) throws Exception {
        cleanTables();
        String sku = "BENCH-" + UUID.randomUUID().toString().substring(0, 8);
        inventoryService.upsertStock(sku, initialStock);

        CountDownLatch ready = new CountDownLatch(concurrentOrders);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<StrategyOutcome>> futures = new ArrayList<>(concurrentOrders);

        long wallStartNanos;
        long wallEndNanos;
        List<StrategyOutcome> outcomes = new ArrayList<>(concurrentOrders);

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < concurrentOrders; i++) {
                final UUID orderId = UUID.randomUUID();
                final String idemKey = sku + "-" + i;
                futures.add(executor.submit(() -> {
                    ready.countDown();
                    if (!start.await(15, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("Start gate timed out");
                    }
                    return fn.reserve(orderId, idemKey, sku, 1);
                }));
            }

            assertThat(ready.await(15, TimeUnit.SECONDS)).isTrue();
            wallStartNanos = System.nanoTime();
            start.countDown();

            for (Future<StrategyOutcome> future : futures) {
                outcomes.add(future.get(60, TimeUnit.SECONDS));
            }
            wallEndNanos = System.nanoTime();
        }

        int succeeded = 0;
        int outOfStock = 0;
        int retryExhausted = 0;
        int errors = 0;
        long totalRetries = 0;
        long[] latenciesNanos = new long[concurrentOrders];
        List<String> errorSamples = new ArrayList<>();

        for (int i = 0; i < outcomes.size(); i++) {
            StrategyOutcome o = outcomes.get(i);
            latenciesNanos[i] = o.latencyNanos();
            totalRetries += o.retries();
            switch (o.status()) {
                case SUCCESS -> succeeded++;
                case OUT_OF_STOCK -> outOfStock++;
                case RETRY_EXHAUSTED -> retryExhausted++;
                case ERROR -> {
                    errors++;
                    if (errorSamples.size() < 5) {
                        errorSamples.add(o.errorDetail());
                    }
                }
            }
        }

        // Strict conservation & correctness assertions on EVERY strategy
        assertThat(errors).as("Errors for %s: %s", name, errorSamples).isZero();
        assertThat(succeeded + outOfStock + retryExhausted).isEqualTo(concurrentOrders);
        if (requireExactFullAllocation) {
            assertThat(succeeded).as("Exact full stock allocation for %s", name).isEqualTo(initialStock);
            assertThat(outOfStock).as("Exact OUT_OF_STOCK count for %s", name).isEqualTo(concurrentOrders - initialStock);
            assertThat(retryExhausted).isZero();
        } else {
            assertThat(succeeded).as("No overselling for %s", name).isBetween(1, initialStock);
        }

        Integer onHand = jdbcTemplate.queryForObject("SELECT on_hand FROM stock_item WHERE sku = ?", Integer.class, sku);
        Integer reserved = jdbcTemplate.queryForObject("SELECT reserved FROM stock_item WHERE sku = ?", Integer.class, sku);
        Integer heldCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM reservation WHERE sku = ? AND status = 'HELD'", Integer.class, sku);
        Integer heldSum = jdbcTemplate.queryForObject(
                "SELECT COALESCE(SUM(quantity), 0) FROM reservation WHERE sku = ? AND status = 'HELD'", Integer.class, sku);

        assertThat(onHand).isEqualTo(initialStock);
        assertThat(reserved).isEqualTo(succeeded);
        assertThat(onHand - reserved).isGreaterThanOrEqualTo(0);
        assertThat(heldCount).isEqualTo(succeeded);
        assertThat(heldSum).isEqualTo(reserved);

        Arrays.sort(latenciesNanos);
        double wallMs = (wallEndNanos - wallStartNanos) / 1_000_000.0;
        double throughput = concurrentOrders / ((wallEndNanos - wallStartNanos) / 1_000_000_000.0);
        double avgMs = Arrays.stream(latenciesNanos).average().orElse(0.0) / 1_000_000.0;

        return new BenchmarkReport(
                name,
                wallMs,
                throughput,
                avgMs,
                percentileMs(latenciesNanos, 0.50),
                percentileMs(latenciesNanos, 0.95),
                percentileMs(latenciesNanos, 0.99),
                latenciesNanos[latenciesNanos.length - 1] / 1_000_000.0,
                succeeded,
                outOfStock,
                totalRetries,
                retryExhausted,
                errors
        );
    }

    private static double percentileMs(long[] sortedNanos, double p) {
        int idx = Math.min(sortedNanos.length - 1, Math.max(0, (int) Math.ceil(p * sortedNanos.length) - 1));
        return sortedNanos[idx] / 1_000_000.0;
    }

    private void cleanTables() {
        jdbcTemplate.execute("DELETE FROM reservation");
        jdbcTemplate.execute("DELETE FROM reservation_order");
        jdbcTemplate.execute("DELETE FROM stock_item");
    }

    @FunctionalInterface
    private interface ReserveFunction {
        StrategyOutcome reserve(UUID orderId, String idempotencyKey, String sku, int quantity);
    }

    private record BenchmarkReport(
            String name,
            double wallMs,
            double throughputOpsPerSec,
            double avgMs,
            double p50Ms,
            double p95Ms,
            double p99Ms,
            double maxMs,
            int succeeded,
            int outOfStock,
            long totalRetries,
            int retryExhausted,
            int errors
    ) {
    }
}
