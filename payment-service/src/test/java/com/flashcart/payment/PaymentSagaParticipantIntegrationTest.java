package com.flashcart.payment;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.common.event.saga.SagaContract;
import com.flashcart.common.event.saga.SagaMessage;
import com.flashcart.common.event.saga.SagaPayloads.ChargePaymentCommand;
import com.flashcart.common.event.saga.SagaPayloads.RefundPaymentCommand;
import com.flashcart.outbox.OutboxRelayProcessor;
import com.flashcart.payment.client.PaymentGatewayClient;
import com.flashcart.payment.gateway.sim.SimGatewayControl;
import com.flashcart.payment.gateway.sim.SimOutcomeMode;
import com.flashcart.payment.saga.PaymentSagaCommandHandler;
import com.flashcart.payment.saga.PaymentSagaInboxRepository;
import com.flashcart.payment.service.PaymentReconciliationService;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "flashcart.payment.saga.enabled=true",
                "flashcart.payment.reconciliation.enabled=false",
                "flashcart.payment.reconciliation.stale-initiated-seconds=30",
                "flashcart.payment.reconciliation.lease-seconds=30",
                "flashcart.payment.sim-gateway.min-latency-ms=0",
                "flashcart.payment.sim-gateway.max-latency-ms=0",
                "flashcart.payment.sim-gateway.timeout-response-delay-ms=0",
                "flashcart.outbox.relay.enabled=false",
                "flashcart.outbox.topic.auto-create=true",
                "spring.datasource.hikari.maximum-pool-size=20"
        }
)
@ActiveProfiles("sim-gateway")
@Import(PaymentSagaParticipantIntegrationTest.ClockConfig.class)
@Testcontainers
class PaymentSagaParticipantIntegrationTest {

    private static final Instant BASE_TIME = Instant.parse("2026-12-11T14:00:00Z");

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16.16-alpine");

    @Container
    @ServiceConnection
    static KafkaContainer kafka = new KafkaContainer("apache/kafka:3.9.2");

    @LocalServerPort
    private int port;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private PaymentGatewayClient gatewayClient;

    @Autowired
    private SimGatewayControl simGatewayControl;

    @Autowired
    private PaymentSagaCommandHandler commandHandler;

    @Autowired
    private PaymentSagaInboxRepository inboxRepository;

    @Autowired
    private PaymentReconciliationService reconciliationService;

    @Autowired
    private OutboxRelayProcessor outboxRelayProcessor;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private MutableClock testClock;

    @Autowired
    private ObjectMapper objectMapper;

    @BeforeEach
    void setUp() {
        gatewayClient.overrideBaseUrl("http://127.0.0.1:" + port + "/sim-gateway");
        simGatewayControl.reset();
        testClock.setInstant(BASE_TIME);
        jdbcTemplate.execute("DELETE FROM outbox_event");
        jdbcTemplate.execute("DELETE FROM payment_command_inbox");
        jdbcTemplate.execute("DELETE FROM payment_refund");
        jdbcTemplate.execute("DELETE FROM payment");
        jdbcTemplate.execute("DELETE FROM sim_gateway_refund");
        jdbcTemplate.execute("DELETE FROM sim_gateway_charge");
    }

    @Test
    void processesChargeViaKafkaAndReplaysStableReplyOnConcurrentDuplicates() throws Exception {
        UUID orderId = UUID.randomUUID();
        UUID corrId = UUID.randomUUID();
        UUID msgId = UUID.randomUUID();

        String cmdJson = objectMapper.writeValueAsString(new SagaMessage<>(
                msgId, orderId, corrId, null, "charge:" + orderId,
                SagaContract.CMD_CHARGE_PAYMENT, SagaContract.SCHEMA_VERSION_V1,
                "order-service", testClock.instant(),
                new ChargePaymentCommand(orderId, 4900L, "USD")
        ));

        // Send via Kafka consumer
        kafkaTemplate.send(SagaContract.TOPIC_PAYMENT_COMMANDS_V1, orderId.toString(), cmdJson)
                .get(10, TimeUnit.SECONDS);
        waitForInboxStatus(msgId, PaymentSagaInboxRepository.STATUS_COMPLETED);

        UUID stableReplyId = jdbcTemplate.queryForObject(
                "SELECT reply_event_id FROM payment_command_inbox WHERE message_id = ?", UUID.class, msgId);
        assertThat(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM sim_gateway_charge", Integer.class)).isEqualTo(1);

        // Relay to Kafka payment.events.v1
        assertThat(outboxRelayProcessor.publishNextBatch()).isEqualTo(1);
        ConsumerRecord<String, String> captured = consumeForOrder(SagaContract.TOPIC_PAYMENT_EVENTS_V1, orderId,
                SagaContract.EVT_PAYMENT_CAPTURED);
        JsonNode json = objectMapper.readTree(captured.value());
        assertThat(json.path("messageId").asText()).isEqualTo(stableReplyId.toString());
        assertThat(json.path("correlationId").asText()).isEqualTo(corrId.toString());
        assertThat(json.path("causationId").asText()).isEqualTo(msgId.toString());

        // 10 concurrent duplicate deliveries of same messageId -> still 1 financial charge, exact same stable replyEventId!
        CountDownLatch ready = new CountDownLatch(10);
        CountDownLatch start = new CountDownLatch(1);
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                futures.add(executor.submit(() -> {
                    ready.countDown();
                    start.await(10, TimeUnit.SECONDS);
                    commandHandler.handleRawCommand(cmdJson);
                    return null;
                }));
            }
            assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
            start.countDown();
            for (Future<?> f : futures) {
                f.get(20, TimeUnit.SECONDS);
            }
        }

        assertThat(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM sim_gateway_charge", Integer.class)).isEqualTo(1);
        List<String> allReplies = jdbcTemplate.queryForList(
                "SELECT payload::text FROM outbox_event WHERE aggregate_id = ? AND event_type = ?",
                String.class, orderId, SagaContract.EVT_PAYMENT_CAPTURED
        );
        assertThat(allReplies).hasSize(11); // 1 original + 10 replays
        for (String p : allReplies) {
            assertThat(objectMapper.readTree(p).path("messageId").asText()).isEqualTo(stableReplyId.toString());
        }
    }

    @Test
    void handlesGatewayUncertaintyRestartResumeUncertainRefundAndPoisonDlt() throws Exception {
        // 1. Gateway uncertainty (CHARGE_BEFORE_TIMEOUT): inbox stays WAITING_RECONCILIATION (zero premature decline!)
        UUID unkOrder = UUID.randomUUID();
        UUID unkCorr = UUID.randomUUID();
        UUID unkMsgId = UUID.randomUUID();
        simGatewayControl.programOutcomes("charge:" + unkOrder, SimOutcomeMode.CHARGE_BEFORE_TIMEOUT);

        commandHandler.handleRawCommand(objectMapper.writeValueAsString(new SagaMessage<>(
                unkMsgId, unkOrder, unkCorr, null, "charge:" + unkOrder,
                SagaContract.CMD_CHARGE_PAYMENT, SagaContract.SCHEMA_VERSION_V1,
                "order-service", testClock.instant(),
                new ChargePaymentCommand(unkOrder, 6500L, "USD")
        )));

        assertThat(jdbcTemplate.queryForObject(
                "SELECT status FROM payment_command_inbox WHERE message_id = ?", String.class, unkMsgId))
                .isEqualTo(PaymentSagaInboxRepository.STATUS_WAITING_RECONCILIATION);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_event WHERE aggregate_id = ?", Integer.class, unkOrder)).isZero();

        // Reconciliation resolves UNKNOWN -> CAPTURED and emits correlated PaymentCaptured!
        testClock.advance(Duration.ofSeconds(35));
        assertThat(reconciliationService.reconcileDue().paymentsResolved()).isEqualTo(1);

        assertThat(jdbcTemplate.queryForObject(
                "SELECT status FROM payment_command_inbox WHERE message_id = ?", String.class, unkMsgId))
                .isEqualTo(PaymentSagaInboxRepository.STATUS_COMPLETED);
        String reconciledPayload = jdbcTemplate.queryForObject(
                "SELECT payload::text FROM outbox_event WHERE aggregate_id = ? AND event_type = ?",
                String.class, unkOrder, SagaContract.EVT_PAYMENT_CAPTURED
        );
        JsonNode recJson = objectMapper.readTree(reconciledPayload);
        assertThat(recJson.path("correlationId").asText()).isEqualTo(unkCorr.toString());
        assertThat(recJson.path("causationId").asText()).isEqualTo(unkMsgId.toString());

        // 2. Uncertain refund compensation (CHARGE_BEFORE_TIMEOUT -> WAITING_RECONCILIATION -> reconciled PaymentRefunded)
        UUID paymentId = UUID.fromString(recJson.path("payload").path("paymentId").asText());
        UUID refMsgId = UUID.randomUUID();
        simGatewayControl.programOutcomes("refund:" + paymentId, SimOutcomeMode.CHARGE_BEFORE_TIMEOUT);
        String refundCmdJson = objectMapper.writeValueAsString(new SagaMessage<>(
                refMsgId, unkOrder, unkCorr, unkMsgId, "refund:" + unkOrder,
                SagaContract.CMD_REFUND_PAYMENT, SagaContract.SCHEMA_VERSION_V1,
                "order-service", testClock.instant(),
                new RefundPaymentCommand(unkOrder, "Late capture after inventory expiry")
        ));
        commandHandler.handleRawCommand(refundCmdJson);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT status FROM payment_command_inbox WHERE message_id = ?", String.class, refMsgId))
                .isEqualTo(PaymentSagaInboxRepository.STATUS_WAITING_RECONCILIATION);

        testClock.advance(Duration.ofSeconds(35));
        assertThat(reconciliationService.reconcileDue().refundsResolved()).isEqualTo(1);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT status FROM payment_command_inbox WHERE message_id = ?", String.class, refMsgId))
                .isEqualTo(PaymentSagaInboxRepository.STATUS_COMPLETED);
        assertThat(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM sim_gateway_refund", Integer.class)).isEqualTo(1);

        // Duplicate RefundPayment replays stable reply without second gateway refund
        commandHandler.handleRawCommand(refundCmdJson);
        assertThat(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM sim_gateway_refund", Integer.class)).isEqualTo(1);

        // 3. Restart recovery: unfinished IN_PROGRESS command resumes cleanly on redelivery
        UUID resumeOrder = UUID.randomUUID();
        UUID resumeMsgId = UUID.randomUUID();
        inboxRepository.claimInProgress(resumeMsgId, resumeOrder, resumeOrder,
                SagaContract.CMD_CHARGE_PAYMENT, "charge:" + resumeOrder, testClock.instant());
        commandHandler.handleRawCommand(objectMapper.writeValueAsString(new SagaMessage<>(
                resumeMsgId, resumeOrder, resumeOrder, null, "charge:" + resumeOrder,
                SagaContract.CMD_CHARGE_PAYMENT, SagaContract.SCHEMA_VERSION_V1,
                "order-service", testClock.instant(),
                new ChargePaymentCommand(resumeOrder, 2100L, "USD")
        )));
        assertThat(jdbcTemplate.queryForObject(
                "SELECT status FROM payment_command_inbox WHERE message_id = ?", String.class, resumeMsgId))
                .isEqualTo(PaymentSagaInboxRepository.STATUS_COMPLETED);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM sim_gateway_charge WHERE idempotency_key = ?", Integer.class, "charge:" + resumeOrder))
                .isEqualTo(1);

        // 4. Poison command routed to payment.commands.v1.DLT
        kafkaTemplate.send(SagaContract.TOPIC_PAYMENT_COMMANDS_V1, "bad-key", "not-json")
                .get(10, TimeUnit.SECONDS);
        List<ConsumerRecord<String, String>> dlt = consumeAny(SagaContract.TOPIC_PAYMENT_COMMANDS_DLT, 1);
        assertThat(dlt).isNotEmpty();
        assertThat(dlt.getFirst().value()).isEqualTo("not-json");
    }

    private void waitForInboxStatus(UUID messageId, String expectedStatus) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 15_000L;
        while (System.currentTimeMillis() < deadline) {
            List<String> rows = jdbcTemplate.queryForList(
                    "SELECT status FROM payment_command_inbox WHERE message_id = ?", String.class, messageId);
            if (!rows.isEmpty() && expectedStatus.equals(rows.getFirst())) {
                return;
            }
            Thread.sleep(100L);
        }
        throw new AssertionError("Timed out waiting for inbox status " + expectedStatus + " on " + messageId);
    }

    private ConsumerRecord<String, String> consumeForOrder(String topic, UUID orderId, String expectedType) throws Exception {
        long deadline = System.currentTimeMillis() + 15_000L;
        try (KafkaConsumer<String, String> consumer = createConsumer()) {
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
        throw new AssertionError("Timed out waiting for " + expectedType + " for order " + orderId);
    }

    private List<ConsumerRecord<String, String>> consumeAny(String topic, int minCount) {
        List<ConsumerRecord<String, String>> collected = new ArrayList<>();
        long deadline = System.currentTimeMillis() + 15_000L;
        try (KafkaConsumer<String, String> consumer = createConsumer()) {
            consumer.subscribe(List.of(topic));
            while (collected.size() < minCount && System.currentTimeMillis() < deadline) {
                consumer.poll(Duration.ofMillis(250)).forEach(collected::add);
            }
        }
        return collected;
    }

    private KafkaConsumer<String, String> createConsumer() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "pay-saga-it-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        return new KafkaConsumer<>(props);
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
