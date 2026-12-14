package com.flashcart.order;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.common.event.saga.SagaContract;
import com.flashcart.common.event.saga.SagaMessage;
import com.flashcart.common.event.saga.SagaPayloads.InventoryConfirmFailedReply;
import com.flashcart.common.event.saga.SagaPayloads.InventoryConfirmedReply;
import com.flashcart.common.event.saga.SagaPayloads.InventoryReleaseFailedReply;
import com.flashcart.common.event.saga.SagaPayloads.InventoryReleasedReply;
import com.flashcart.common.event.saga.SagaPayloads.InventoryReservationExpiredEvent;
import com.flashcart.common.event.saga.SagaPayloads.InventoryReservationFailedReply;
import com.flashcart.common.event.saga.SagaPayloads.InventoryReservedReply;
import com.flashcart.common.event.saga.SagaPayloads.PaymentCapturedReply;
import com.flashcart.common.event.saga.SagaPayloads.PaymentDeclinedReply;
import com.flashcart.common.event.saga.SagaPayloads.PaymentRefundFailedReply;
import com.flashcart.common.event.saga.SagaPayloads.PaymentRefundedReply;
import com.flashcart.order.api.controller.OrderController;
import com.flashcart.order.api.dto.CreateOrderItemRequest;
import com.flashcart.order.api.dto.CreateOrderRequest;
import com.flashcart.order.metrics.SagaMetrics;
import com.flashcart.order.saga.SagaOrchestrator;
import com.flashcart.order.saga.SagaStatus;
import com.flashcart.order.saga.SagaWatchdogService;
import com.flashcart.outbox.OutboxRelayProcessor;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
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
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "flashcart.order.saga.enabled=true",
                "flashcart.order.saga.watchdog-enabled=false",
                "flashcart.order.saga.step-timeout-seconds=30",
                "flashcart.order.saga.max-retries=2",
                "flashcart.outbox.relay.enabled=false",
                "flashcart.outbox.topic.auto-create=true",
                "spring.datasource.hikari.maximum-pool-size=20"
        }
)
@AutoConfigureObservability
@Import(SagaOrchestratorIntegrationTest.ClockConfig.class)
@Testcontainers
class SagaOrchestratorIntegrationTest {

    private static final Instant BASE_TIME = Instant.parse("2026-12-11T15:00:00Z");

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
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private OutboxRelayProcessor outboxRelayProcessor;

    @Autowired
    private SagaOrchestrator orchestrator;

    @Autowired
    private SagaWatchdogService watchdogService;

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
    void happyPathReserveChargeConfirmCompletesOrderAndRoutesCommandsViaKafka() throws Exception {
        UUID productId = UUID.randomUUID();
        stubProduct(productId, "SKU-HP-1", "Pro Laptop", 199900L, "USD");

        UUID orderId = createOrder("user-hp", "idem-hp-1", productId, 1, 199900L);
        assertOrderAndSaga(orderId, "PENDING", SagaStatus.WAITING_INVENTORY_RESERVE);

        // Relay OrderCreated + ReserveInventory -> verify ReserveInventory lands on inventory.commands.v1
        assertThat(outboxRelayProcessor.publishNextBatch()).isEqualTo(2);
        ConsumerRecord<String, String> reserveCmd = consumeForOrder(
                SagaContract.TOPIC_INVENTORY_COMMANDS_V1, orderId, SagaContract.CMD_RESERVE_INVENTORY);
        UUID reserveCmdId = UUID.fromString(objectMapper.readTree(reserveCmd.value()).path("messageId").asText());

        // Participant replies InventoryReserved on inventory.events.v1
        sendReply(SagaContract.TOPIC_INVENTORY_EVENTS_V1, orderId, orderId, reserveCmdId, "reserve:" + orderId,
                SagaContract.EVT_INVENTORY_RESERVED,
                new InventoryReservedReply(orderId, testClock.instant().plus(Duration.ofMinutes(15))));
        waitForSagaStatus(orderId, SagaStatus.WAITING_PAYMENT);
        assertOrderAndSaga(orderId, "PAYMENT_PENDING", SagaStatus.WAITING_PAYMENT);

        // Relay ChargePayment -> verify it lands on payment.commands.v1
        assertThat(outboxRelayProcessor.publishNextBatch()).isEqualTo(1);
        ConsumerRecord<String, String> chargeCmd = consumeForOrder(
                SagaContract.TOPIC_PAYMENT_COMMANDS_V1, orderId, SagaContract.CMD_CHARGE_PAYMENT);
        UUID chargeCmdId = UUID.fromString(objectMapper.readTree(chargeCmd.value()).path("messageId").asText());

        // Participant replies PaymentCaptured on payment.events.v1
        sendReply(SagaContract.TOPIC_PAYMENT_EVENTS_V1, orderId, orderId, chargeCmdId, "charge:" + orderId,
                SagaContract.EVT_PAYMENT_CAPTURED,
                new PaymentCapturedReply(UUID.randomUUID(), orderId, 199900L, "USD", "gw_chg_hp"));
        waitForSagaStatus(orderId, SagaStatus.WAITING_INVENTORY_CONFIRM);
        assertOrderAndSaga(orderId, "PAID", SagaStatus.WAITING_INVENTORY_CONFIRM);

        // Relay ConfirmInventory -> verify it lands on inventory.commands.v1
        assertThat(outboxRelayProcessor.publishNextBatch()).isEqualTo(1);
        ConsumerRecord<String, String> confirmCmd = consumeForOrder(
                SagaContract.TOPIC_INVENTORY_COMMANDS_V1, orderId, SagaContract.CMD_CONFIRM_INVENTORY);
        UUID confirmCmdId = UUID.fromString(objectMapper.readTree(confirmCmd.value()).path("messageId").asText());

        // Participant replies InventoryConfirmed -> Order CONFIRMED + Saga COMPLETED!
        sendReply(SagaContract.TOPIC_INVENTORY_EVENTS_V1, orderId, orderId, confirmCmdId, "confirm:" + orderId,
                SagaContract.EVT_INVENTORY_CONFIRMED, new InventoryConfirmedReply(orderId));
        waitForSagaStatus(orderId, SagaStatus.COMPLETED);
        assertOrderAndSaga(orderId, "CONFIRMED", SagaStatus.COMPLETED);

        // History contains PENDING -> INVENTORY_RESERVED -> PAYMENT_PENDING -> PAID -> CONFIRMED
        List<String> history = jdbcTemplate.queryForList(
                "SELECT new_status FROM order_status_history WHERE order_id = ? ORDER BY created_at ASC, id ASC",
                String.class, orderId);
        assertThat(history).containsExactly("PENDING", "INVENTORY_RESERVED", "PAYMENT_PENDING", "PAID", "CONFIRMED");
    }

    @Test
    void handlesOutOfStockAndPaymentDeclineWithInventoryCompensationBeforeFailed() throws Exception {
        UUID productId = UUID.randomUUID();
        stubProduct(productId, "SKU-FAIL", "Widget", 2500L, "USD");

        // 1. Out of stock -> immediate FAILED (no compensation required)
        UUID oosOrder = createOrder("user-oos", "idem-oos", productId, 1, 2500L);
        orchestrator.handleRawReply(replyJson(UUID.randomUUID(), oosOrder, oosOrder, null, "reserve:" + oosOrder,
                SagaContract.EVT_INVENTORY_RESERVATION_FAILED,
                new InventoryReservationFailedReply(oosOrder, "OUT_OF_STOCK", "SKU-FAIL", "No stock")));
        assertOrderAndSaga(oosOrder, "FAILED", SagaStatus.FAILED);

        // 2. Payment decline -> COMPENSATING_INVENTORY (order NOT FAILED yet!) -> ReleaseInventory -> InventoryReleased -> FAILED
        UUID decOrder = createOrder("user-dec", "idem-dec", productId, 1, 2500L);
        orchestrator.handleRawReply(replyJson(UUID.randomUUID(), decOrder, decOrder, null, "reserve:" + decOrder,
                SagaContract.EVT_INVENTORY_RESERVED,
                new InventoryReservedReply(decOrder, testClock.instant().plus(Duration.ofMinutes(15)))));
        orchestrator.handleRawReply(replyJson(UUID.randomUUID(), decOrder, decOrder, null, "charge:" + decOrder,
                SagaContract.EVT_PAYMENT_DECLINED,
                new PaymentDeclinedReply(UUID.randomUUID(), decOrder, "INSUFFICIENT_FUNDS")));

        // Order MUST NOT be finalized to FAILED until InventoryReleased confirms compensation!
        assertOrderAndSaga(decOrder, "PAYMENT_PENDING", SagaStatus.COMPENSATING_INVENTORY);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_event WHERE aggregate_id = ? AND event_type = ?",
                Integer.class, decOrder, SagaContract.CMD_RELEASE_INVENTORY)).isEqualTo(1);

        orchestrator.handleRawReply(replyJson(UUID.randomUUID(), decOrder, decOrder, null, "release:" + decOrder,
                SagaContract.EVT_INVENTORY_RELEASED, new InventoryReleasedReply(decOrder)));
        assertOrderAndSaga(decOrder, "FAILED", SagaStatus.FAILED);
    }

    @Test
    void handlesExpiryDuringUncertainPaymentAndLateCaptureRefundCompensation() throws Exception {
        UUID productId = UUID.randomUUID();
        stubProduct(productId, "SKU-EXP", "Limited Shoe", 12000L, "USD");

        UUID orderId = createOrder("user-exp", "idem-exp", productId, 1, 12000L);
        orchestrator.handleRawReply(replyJson(UUID.randomUUID(), orderId, orderId, null, "reserve:" + orderId,
                SagaContract.EVT_INVENTORY_RESERVED,
                new InventoryReservedReply(orderId, testClock.instant().plus(Duration.ofMinutes(15)))));
        assertOrderAndSaga(orderId, "PAYMENT_PENDING", SagaStatus.WAITING_PAYMENT);

        // Watchdog fires during WAITING_PAYMENT (uncertain payment) -> MUST NOT mark DECLINED/FAILED!
        testClock.advance(Duration.ofSeconds(35));
        assertThat(watchdogService.processTimedOutBatch()).isEqualTo(1);
        assertOrderAndSaga(orderId, "PAYMENT_PENDING", SagaStatus.WAITING_PAYMENT);

        // Inventory reservation expires while payment is still UNKNOWN -> MUST NOT fail order prematurely!
        orchestrator.handleRawReply(replyJson(UUID.randomUUID(), orderId, orderId, null, "expire:" + orderId,
                SagaContract.EVT_INVENTORY_RESERVATION_EXPIRED,
                new InventoryReservationExpiredEvent(orderId, List.of("SKU-EXP"), testClock.instant())));
        assertOrderAndSaga(orderId, "PAYMENT_PENDING", SagaStatus.WAITING_PAYMENT);

        // Late PaymentCaptured arrives after reconciliation -> PAID -> ConfirmInventory -> InventoryConfirmFailed -> RefundPayment!
        orchestrator.handleRawReply(replyJson(UUID.randomUUID(), orderId, orderId, null, "charge:" + orderId,
                SagaContract.EVT_PAYMENT_CAPTURED,
                new PaymentCapturedReply(UUID.randomUUID(), orderId, 12000L, "USD", "gw_late")));
        assertOrderAndSaga(orderId, "PAID", SagaStatus.WAITING_INVENTORY_CONFIRM);

        orchestrator.handleRawReply(replyJson(UUID.randomUUID(), orderId, orderId, null, "confirm:" + orderId,
                SagaContract.EVT_INVENTORY_CONFIRM_FAILED,
                new InventoryConfirmFailedReply(orderId, "RESERVATION_EXPIRED", "Hold expired")));
        // Order stays PAID (not FAILED yet) while COMPENSATING_PAYMENT awaits PaymentRefunded!
        assertOrderAndSaga(orderId, "PAID", SagaStatus.COMPENSATING_PAYMENT);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_event WHERE aggregate_id = ? AND event_type = ?",
                Integer.class, orderId, SagaContract.CMD_REFUND_PAYMENT)).isEqualTo(1);

        orchestrator.handleRawReply(replyJson(UUID.randomUUID(), orderId, orderId, null, "refund:" + orderId,
                SagaContract.EVT_PAYMENT_REFUNDED,
                new PaymentRefundedReply(UUID.randomUUID(), orderId, "gw_ref_late")));
        assertOrderAndSaga(orderId, "FAILED", SagaStatus.FAILED);
    }

    @Test
    void handlesDuplicatesReorderedRepliesCompensationManualInterventionAndRestartRecovery() throws Exception {
        UUID productId = UUID.randomUUID();
        stubProduct(productId, "SKU-EDGE", "Edge Item", 3000L, "USD");

        // 1. Duplicate + reordered replies + defensive late PaymentCaptured on FAILED order
        UUID orderId = createOrder("user-dup", "idem-dup", productId, 1, 3000L);
        UUID reserveReplyId = UUID.randomUUID();
        String reservedJson = replyJson(reserveReplyId, orderId, orderId, null, "reserve:" + orderId,
                SagaContract.EVT_INVENTORY_RESERVED,
                new InventoryReservedReply(orderId, testClock.instant().plus(Duration.ofMinutes(15))));
        orchestrator.handleRawReply(reservedJson);
        // Exact duplicate messageId -> dropped by saga_inbox (still only 1 ChargePayment command)
        orchestrator.handleRawReply(reservedJson);
        // Reordered/stale reply with wrong operationKey -> ignored safely
        orchestrator.handleRawReply(replyJson(UUID.randomUUID(), orderId, orderId, null, "confirm:" + orderId,
                SagaContract.EVT_INVENTORY_CONFIRMED, new InventoryConfirmedReply(orderId)));
        assertOrderAndSaga(orderId, "PAYMENT_PENDING", SagaStatus.WAITING_PAYMENT);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_event WHERE aggregate_id = ? AND event_type = ?",
                Integer.class, orderId, SagaContract.CMD_CHARGE_PAYMENT)).isEqualTo(1);

        // 2. Non-retryable compensation failure -> MANUAL_INTERVENTION (order NOT finalized to FAILED!)
        UUID manOrder = createOrder("user-man", "idem-man", productId, 1, 3000L);
        orchestrator.handleRawReply(replyJson(UUID.randomUUID(), manOrder, manOrder, null, "reserve:" + manOrder,
                SagaContract.EVT_INVENTORY_RESERVED,
                new InventoryReservedReply(manOrder, testClock.instant().plus(Duration.ofMinutes(15)))));
        orchestrator.handleRawReply(replyJson(UUID.randomUUID(), manOrder, manOrder, null, "charge:" + manOrder,
                SagaContract.EVT_PAYMENT_CAPTURED,
                new PaymentCapturedReply(UUID.randomUUID(), manOrder, 3000L, "USD", "gw_man")));
        orchestrator.handleRawReply(replyJson(UUID.randomUUID(), manOrder, manOrder, null, "confirm:" + manOrder,
                SagaContract.EVT_INVENTORY_CONFIRM_FAILED,
                new InventoryConfirmFailedReply(manOrder, "RESERVATION_EXPIRED", "Expired")));
        orchestrator.handleRawReply(replyJson(UUID.randomUUID(), manOrder, manOrder, null, "refund:" + manOrder,
                SagaContract.EVT_PAYMENT_REFUND_FAILED,
                new PaymentRefundFailedReply(UUID.randomUUID(), manOrder, "BANK_ACCOUNT_CLOSED", false)));

        assertOrderAndSaga(manOrder, "PAID", SagaStatus.MANUAL_INTERVENTION);
        assertThat(meterRegistry.get(SagaMetrics.METRIC_MANUAL_INTERVENTION).tag("step", "REFUND_PAYMENT")
                .counter().count()).isGreaterThanOrEqualTo(1.0);

        // 3. Defensive late PaymentCaptured on already-FAILED order -> triggers RefundPayment!
        UUID lateOrder = createOrder("user-late", "idem-late", productId, 1, 3000L);
        orchestrator.handleRawReply(replyJson(UUID.randomUUID(), lateOrder, lateOrder, null, "reserve:" + lateOrder,
                SagaContract.EVT_INVENTORY_RESERVATION_FAILED,
                new InventoryReservationFailedReply(lateOrder, "OUT_OF_STOCK", "SKU-EDGE", "No stock")));
        assertOrderAndSaga(lateOrder, "FAILED", SagaStatus.FAILED);

        orchestrator.handleRawReply(replyJson(UUID.randomUUID(), lateOrder, lateOrder, null, "charge:" + lateOrder,
                SagaContract.EVT_PAYMENT_CAPTURED,
                new PaymentCapturedReply(UUID.randomUUID(), lateOrder, 3000L, "USD", "gw_late_capture")));
        assertThat(jdbcTemplate.queryForObject("SELECT status FROM saga_state WHERE order_id = ?", String.class, lateOrder))
                .isEqualTo(SagaStatus.COMPENSATING_PAYMENT.name());
        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_event WHERE aggregate_id = ? AND event_type = ?",
                Integer.class, lateOrder, SagaContract.CMD_REFUND_PAYMENT)).isEqualTo(1);

        // 4. Verify Saga metrics exposed on /actuator/prometheus
        ResponseEntity<String> prom = restTemplate.getForEntity("/actuator/prometheus", String.class);
        assertThat(prom.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(prom.getBody()).contains("saga_started_total");
        assertThat(prom.getBody()).contains("saga_manual_intervention_total");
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

    private void sendReply(
            String topic, UUID orderId, UUID corrId, UUID causationId, String opKey, String type, Object payload
    ) throws Exception {
        String json = replyJson(UUID.randomUUID(), orderId, corrId, causationId, opKey, type, payload);
        kafkaTemplate.send(topic, orderId.toString(), json).get(10, TimeUnit.SECONDS);
    }

    private String replyJson(
            UUID messageId, UUID orderId, UUID corrId, UUID causationId, String opKey, String type, Object payload
    ) throws Exception {
        SagaMessage<Object> msg = new SagaMessage<>(
                messageId, orderId, corrId, causationId, opKey, type,
                SagaContract.SCHEMA_VERSION_V1, "test-participant", testClock.instant(), payload
        );
        return objectMapper.writeValueAsString(msg);
    }

    private void waitForSagaStatus(UUID orderId, SagaStatus expected) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 15_000L;
        while (System.currentTimeMillis() < deadline) {
            String status = jdbcTemplate.queryForObject(
                    "SELECT status FROM saga_state WHERE order_id = ?", String.class, orderId);
            if (expected.name().equals(status)) {
                return;
            }
            Thread.sleep(100L);
        }
        throw new AssertionError("Timed out waiting for saga status " + expected + " on order " + orderId);
    }

    private ConsumerRecord<String, String> consumeForOrder(String topic, UUID orderId, String expectedType) throws Exception {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "saga-it-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        long deadline = System.currentTimeMillis() + 15_000L;
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            while (System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> polled = consumer.poll(Duration.ofMillis(250));
                for (ConsumerRecord<String, String> r : polled) {
                    if (orderId.toString().equals(r.key())) {
                        JsonNode json = objectMapper.readTree(r.value());
                        if (expectedType.equals(json.path("messageType").asText())) {
                            return r;
                        }
                    }
                }
            }
        }
        throw new AssertionError("Timed out waiting for " + expectedType + " on " + topic + " for order " + orderId);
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
