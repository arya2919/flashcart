package com.flashcart.order;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.common.event.saga.SagaContract;
import com.flashcart.common.event.saga.SagaMessage;
import com.flashcart.common.event.saga.SagaPayloads.InventoryConfirmedReply;
import com.flashcart.common.event.saga.SagaPayloads.InventoryReleaseFailedReply;
import com.flashcart.common.event.saga.SagaPayloads.InventoryReservedReply;
import com.flashcart.common.event.saga.SagaPayloads.PaymentCapturedReply;
import com.flashcart.common.event.saga.SagaPayloads.PaymentDeclinedReply;
import com.flashcart.order.api.controller.OrderController;
import com.flashcart.order.api.dto.CreateOrderItemRequest;
import com.flashcart.order.api.dto.CreateOrderRequest;
import com.flashcart.order.metrics.SagaMetrics;
import com.flashcart.order.saga.SagaOrchestrator;
import com.flashcart.order.saga.SagaStatus;
import com.flashcart.order.saga.SagaWatchdogService;
import com.flashcart.outbox.OutboxHeaderCustomizer;
import com.flashcart.outbox.OutboxRelayMetrics;
import com.flashcart.outbox.OutboxRelayProcessor;
import com.flashcart.outbox.OutboxRelayProperties;
import com.flashcart.outbox.OutboxStore;
import com.flashcart.outbox.OutboxTopicResolver;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Closes uncovered Saga failure gaps identified in docs/plans/p7-saga-failure-tests.md:
 * 1. Concurrent watchdog + reply race on the same orderId.
 * 2. Retryable compensation exhaustion -> MANUAL_INTERVENTION & ConfirmInventory timeout -> RefundPayment.
 * 3. Delayed/unpublished outbox recovery after Kafka outage driving full Saga completion.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "flashcart.order.saga.enabled=false",
                "flashcart.order.saga.watchdog-enabled=false",
                "flashcart.order.saga.step-timeout-seconds=30",
                "flashcart.order.saga.max-retries=2",
                "flashcart.outbox.relay.enabled=false",
                "flashcart.outbox.topic.auto-create=true",
                "spring.datasource.hikari.maximum-pool-size=20"
        }
)
@Import(SagaFailureRecoveryIntegrationTest.ClockConfig.class)
@Testcontainers
class SagaFailureRecoveryIntegrationTest {

    private static final Instant BASE_TIME = Instant.parse("2026-12-11T16:00:00Z");

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16.16-alpine");

    @Container
    @ServiceConnection
    static KafkaContainer kafka = new KafkaContainer("apache/kafka:3.9.2");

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
    private SagaOrchestrator orchestrator;

    @Autowired
    private SagaWatchdogService watchdogService;

    @Autowired
    private OutboxRelayProcessor outboxRelayProcessor;

    @Autowired
    private OutboxStore outboxStore;

    @Autowired
    private OutboxRelayProperties outboxProperties;

    @Autowired
    private OutboxTopicResolver topicResolver;

    @Autowired
    private OutboxHeaderCustomizer headerCustomizer;

    @Autowired
    private OutboxRelayMetrics outboxMetrics;

    @Autowired
    private PlatformTransactionManager transactionManager;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private MeterRegistry meterRegistry;

    @Autowired
    private MutableClock testClock;

    @Autowired
    private ObjectMapper objectMapper;

    @BeforeEach
    void setUp() {
        catalogWireMock.resetAll();
        testClock.setInstant(BASE_TIME);
        jdbcTemplate.execute("DELETE FROM outbox_event");
        jdbcTemplate.execute("DELETE FROM saga_inbox");
        jdbcTemplate.execute("DELETE FROM saga_state");
        jdbcTemplate.execute("DELETE FROM order_idempotency");
        jdbcTemplate.execute("DELETE FROM order_status_history");
        jdbcTemplate.execute("DELETE FROM order_item");
        jdbcTemplate.execute("DELETE FROM orders");
    }

    @Test
    void concurrentWatchdogAndReplyProcessingSerializeCleanlyWithoutLostTransitions() throws Exception {
        UUID productId = UUID.randomUUID();
        stubProduct(productId, "SKU-RACE", "Race Item", 4500L, "USD");

        // Repeat 5 times to exercise both lock orderings (watchdog-first vs reply-first)
        for (int iter = 0; iter < 5; iter++) {
            testClock.setInstant(BASE_TIME.plus(Duration.ofHours(iter)));
            UUID orderId = createOrder("user-race-" + iter, "idem-race-" + iter, productId, 1, 4500L);
            // Advance clock past 30s deadline so watchdog considers this order due
            testClock.advance(Duration.ofSeconds(35));

            String reservedReply = replyJson(UUID.randomUUID(), orderId, orderId, "reserve:" + orderId,
                    SagaContract.EVT_INVENTORY_RESERVED,
                    new InventoryReservedReply(orderId, testClock.instant().plus(Duration.ofMinutes(15))));

            CountDownLatch ready = new CountDownLatch(2);
            CountDownLatch start = new CountDownLatch(1);
            try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
                Future<?> watchdogFuture = executor.submit(() -> {
                    ready.countDown();
                    start.await(10, TimeUnit.SECONDS);
                    watchdogService.processTimedOutBatch();
                    return null;
                });
                Future<?> replyFuture = executor.submit(() -> {
                    ready.countDown();
                    start.await(10, TimeUnit.SECONDS);
                    orchestrator.handleRawReply(reservedReply);
                    return null;
                });

                assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
                start.countDown();
                watchdogFuture.get(15, TimeUnit.SECONDS);
                replyFuture.get(15, TimeUnit.SECONDS);
            }

            // Regardless of which thread acquired FOR UPDATE first, InventoryReserved MUST advance order to PAYMENT_PENDING
            assertOrderAndSaga(orderId, "PAYMENT_PENDING", SagaStatus.WAITING_PAYMENT);
            assertThat(jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM outbox_event WHERE aggregate_id = ? AND event_type = ?",
                    Integer.class, orderId, SagaContract.CMD_CHARGE_PAYMENT)).isEqualTo(1);
        }
    }

    @Test
    void retryableCompensationExhaustionEscalatesToManualInterventionAndConfirmTimeoutTriggersRefund() throws Exception {
        UUID productId = UUID.randomUUID();
        stubProduct(productId, "SKU-COMP", "Comp Item", 6000L, "USD");

        // 1. Retryable InventoryReleaseFailed exhausts maxRetries=2 -> MANUAL_INTERVENTION (order stays PAYMENT_PENDING!)
        UUID relOrder = createOrder("user-comp1", "idem-comp1", productId, 1, 6000L);
        orchestrator.handleRawReply(replyJson(UUID.randomUUID(), relOrder, relOrder, "reserve:" + relOrder,
                SagaContract.EVT_INVENTORY_RESERVED,
                new InventoryReservedReply(relOrder, testClock.instant().plus(Duration.ofMinutes(15)))));
        orchestrator.handleRawReply(replyJson(UUID.randomUUID(), relOrder, relOrder, "charge:" + relOrder,
                SagaContract.EVT_PAYMENT_DECLINED,
                new PaymentDeclinedReply(UUID.randomUUID(), relOrder, "DECLINED")));
        assertOrderAndSaga(relOrder, "PAYMENT_PENDING", SagaStatus.COMPENSATING_INVENTORY);

        // Retry 1 (retryable=true)
        orchestrator.handleRawReply(replyJson(UUID.randomUUID(), relOrder, relOrder, "release:" + relOrder,
                SagaContract.EVT_INVENTORY_RELEASE_FAILED,
                new InventoryReleaseFailedReply(relOrder, "TRANSIENT_DB", "Transient lock", true)));
        assertOrderAndSaga(relOrder, "PAYMENT_PENDING", SagaStatus.COMPENSATING_INVENTORY);

        // Retry 2 (retryable=true)
        orchestrator.handleRawReply(replyJson(UUID.randomUUID(), relOrder, relOrder, "release:" + relOrder,
                SagaContract.EVT_INVENTORY_RELEASE_FAILED,
                new InventoryReleaseFailedReply(relOrder, "TRANSIENT_DB", "Transient lock", true)));
        assertOrderAndSaga(relOrder, "PAYMENT_PENDING", SagaStatus.COMPENSATING_INVENTORY);

        // 3rd failure exceeds maxRetries=2 -> escalates to MANUAL_INTERVENTION without finalizing order to FAILED!
        orchestrator.handleRawReply(replyJson(UUID.randomUUID(), relOrder, relOrder, "release:" + relOrder,
                SagaContract.EVT_INVENTORY_RELEASE_FAILED,
                new InventoryReleaseFailedReply(relOrder, "TRANSIENT_DB", "Still failing", true)));
        assertOrderAndSaga(relOrder, "PAYMENT_PENDING", SagaStatus.MANUAL_INTERVENTION);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_event WHERE aggregate_id = ? AND event_type = ?",
                Integer.class, relOrder, SagaContract.CMD_RELEASE_INVENTORY)).isEqualTo(3);
        assertThat(meterRegistry.get(SagaMetrics.METRIC_MANUAL_INTERVENTION)
                .tag("step", "RELEASE_INVENTORY").counter().count()).isGreaterThanOrEqualTo(1.0);

        // 2. WAITING_INVENTORY_CONFIRM watchdog exhaustion -> automatically enters COMPENSATING_PAYMENT (RefundPayment)!
        UUID confOrder = createOrder("user-comp2", "idem-comp2", productId, 1, 6000L);
        orchestrator.handleRawReply(replyJson(UUID.randomUUID(), confOrder, confOrder, "reserve:" + confOrder,
                SagaContract.EVT_INVENTORY_RESERVED,
                new InventoryReservedReply(confOrder, testClock.instant().plus(Duration.ofMinutes(15)))));
        orchestrator.handleRawReply(replyJson(UUID.randomUUID(), confOrder, confOrder, "charge:" + confOrder,
                SagaContract.EVT_PAYMENT_CAPTURED,
                new PaymentCapturedReply(UUID.randomUUID(), confOrder, 6000L, "USD", "gw_conf_to")));
        assertOrderAndSaga(confOrder, "PAID", SagaStatus.WAITING_INVENTORY_CONFIRM);

        // Exhaust 2 retries + final timeout via watchdog
        for (int step = 0; step < 3; step++) {
            testClock.advance(Duration.ofMinutes(5));
            assertThat(watchdogService.processTimedOutBatch()).isEqualTo(1);
        }

        assertOrderAndSaga(confOrder, "PAID", SagaStatus.COMPENSATING_PAYMENT);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_event WHERE aggregate_id = ? AND event_type = ?",
                Integer.class, confOrder, SagaContract.CMD_REFUND_PAYMENT)).isEqualTo(1);
    }

    @Test
    @SuppressWarnings("unchecked")
    void delayedUnpublishedOutboxSurvivesKafkaOutageAndCompletesSagaAfterRecovery() throws Exception {
        UUID productId = UUID.randomUUID();
        stubProduct(productId, "SKU-OUTAGE", "Outage Item", 8000L, "USD");

        UUID orderId = createOrder("user-outage", "idem-outage", productId, 1, 8000L);
        assertThat(outboxStore.countPending()).isEqualTo(2L); // OrderCreated + ReserveInventory

        // Simulate Kafka outage during relay -> rows remain unpublished in PostgreSQL
        KafkaTemplate<String, String> failingKafka = mock(KafkaTemplate.class);
        when(failingKafka.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("Simulated Kafka broker outage")));
        OutboxRelayProcessor failingRelay = new OutboxRelayProcessor(
                outboxStore, failingKafka, transactionManager, outboxProperties,
                topicResolver, headerCustomizer, outboxMetrics
        );
        assertThat(failingRelay.publishNextBatch()).isZero();
        assertThat(outboxStore.countPending()).isEqualTo(2L);

        // Broker recovers -> real outboxRelayProcessor delivers pending OrderCreated + ReserveInventory
        assertThat(outboxRelayProcessor.publishNextBatch()).isEqualTo(2);
        assertThat(outboxStore.countPending()).isZero();

        // Complete Saga from durable saga_state
        orchestrator.handleRawReply(replyJson(UUID.randomUUID(), orderId, orderId, "reserve:" + orderId,
                SagaContract.EVT_INVENTORY_RESERVED,
                new InventoryReservedReply(orderId, testClock.instant().plus(Duration.ofMinutes(15)))));
        orchestrator.handleRawReply(replyJson(UUID.randomUUID(), orderId, orderId, "charge:" + orderId,
                SagaContract.EVT_PAYMENT_CAPTURED,
                new PaymentCapturedReply(UUID.randomUUID(), orderId, 8000L, "USD", "gw_outage_ok")));
        orchestrator.handleRawReply(replyJson(UUID.randomUUID(), orderId, orderId, "confirm:" + orderId,
                SagaContract.EVT_INVENTORY_CONFIRMED,
                new InventoryConfirmedReply(orderId)));

        assertOrderAndSaga(orderId, "CONFIRMED", SagaStatus.COMPLETED);
        assertThat(outboxRelayProcessor.publishNextBatch()).isEqualTo(3); // ChargePayment + ConfirmInventory + OrderConfirmed
        assertThat(outboxStore.countPending()).isZero();
    }

    private UUID createOrder(String userId, String idemKey, UUID productId, int qty, long priceCents) throws Exception {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set(OrderController.USER_ID_HEADER, userId);
        headers.set(OrderController.IDEMPOTENCY_KEY_HEADER, idemKey);
        ResponseEntity<String> resp = restTemplate.exchange(
                "/orders", HttpMethod.POST,
                new HttpEntity<>(new CreateOrderRequest("USD", List.of(
                        new CreateOrderItemRequest(productId, qty, priceCents))), headers),
                String.class
        );
        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        return UUID.fromString(objectMapper.readTree(resp.getBody()).path("id").asText());
    }

    private void assertOrderAndSaga(UUID orderId, String expectedOrderStatus, SagaStatus expectedSagaStatus) {
        String orderStatus = jdbcTemplate.queryForObject("SELECT status FROM orders WHERE id = ?", String.class, orderId);
        String sagaStatus = jdbcTemplate.queryForObject("SELECT status FROM saga_state WHERE order_id = ?", String.class, orderId);
        assertThat(orderStatus).isEqualTo(expectedOrderStatus);
        assertThat(sagaStatus).isEqualTo(expectedSagaStatus.name());
    }

    private String replyJson(UUID messageId, UUID orderId, UUID corrId, String opKey, String type, Object payload) throws Exception {
        SagaMessage<Object> msg = new SagaMessage<>(
                messageId, orderId, corrId, null, opKey, type,
                SagaContract.SCHEMA_VERSION_V1, "test-participant", testClock.instant(), payload
        );
        return objectMapper.writeValueAsString(msg);
    }

    private void stubProduct(UUID id, String sku, String name, long priceCents, String currency) {
        String json = String.format(
                """
                {
                  "id": "%s",
                  "sku": "%s",
                  "name": "%s",
                  "description": "Test",
                  "priceCents": %d,
                  "currency": "%s",
                  "categoryId": "%s",
                  "status": "ACTIVE",
                  "version": 1
                }
                """,
                id, sku, name, priceCents, currency, UUID.randomUUID()
        );
        catalogWireMock.stubFor(get(urlEqualTo("/products/" + id))
                .willReturn(aResponse()
                        .withStatus(200)
                        .withHeader("Content-Type", MediaType.APPLICATION_JSON_VALUE)
                        .withBody(json)));
    }

    @TestConfiguration
    static class ClockConfig {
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
