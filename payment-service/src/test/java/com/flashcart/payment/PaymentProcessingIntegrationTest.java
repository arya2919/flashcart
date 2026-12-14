package com.flashcart.payment;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.outbox.OutboxRelayMetrics;
import com.flashcart.outbox.OutboxRelayProcessor;
import com.flashcart.payment.api.controller.PaymentController;
import com.flashcart.payment.api.dto.PaymentDtos.ChargePaymentRequest;
import com.flashcart.payment.client.PaymentGatewayClient;
import com.flashcart.payment.gateway.sim.SimGatewayControl;
import com.flashcart.payment.gateway.sim.SimGatewayDtos.SimChargeRequest;
import com.flashcart.payment.gateway.sim.SimGatewayService;
import com.flashcart.payment.gateway.sim.SimOutcomeMode;
import com.flashcart.payment.metrics.PaymentMetrics;
import com.flashcart.payment.repository.PaymentJdbcRepository;
import com.flashcart.payment.service.PaymentReconciliationService;
import com.flashcart.payment.service.PaymentReconciliationService.ReconciliationSummary;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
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
import org.springframework.test.context.ActiveProfiles;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.nio.charset.StandardCharsets;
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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "flashcart.payment.saga.enabled=false",
                "flashcart.payment.gateway.read-timeout-ms=2000",
                "flashcart.payment.reconciliation.enabled=false",
                "flashcart.payment.reconciliation.batch-size=2",
                "flashcart.payment.reconciliation.stale-initiated-seconds=30",
                "flashcart.payment.reconciliation.lease-seconds=30",
                "flashcart.payment.sim-gateway.min-latency-ms=0",
                "flashcart.payment.sim-gateway.max-latency-ms=0",
                "flashcart.payment.sim-gateway.timeout-response-delay-ms=0",
                "flashcart.outbox.relay.enabled=false",
                "flashcart.outbox.topic.name=payment.events.v1",
                "flashcart.outbox.topic.auto-create=true",
                "spring.datasource.hikari.maximum-pool-size=20"
        }
)
@ActiveProfiles("sim-gateway")
@AutoConfigureObservability
@Import(PaymentProcessingIntegrationTest.ClockTestConfig.class)
@Testcontainers
class PaymentProcessingIntegrationTest {

    private static final Instant BASE_TIME = Instant.parse("2026-12-11T12:00:00Z");

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16.16-alpine");

    @Container
    @ServiceConnection
    static KafkaContainer kafka = new KafkaContainer("apache/kafka:3.9.2");

    @LocalServerPort
    private int port;

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private PaymentGatewayClient gatewayClient;

    @Autowired
    private SimGatewayControl simGatewayControl;

    @Autowired
    private SimGatewayService simGatewayService;

    @Autowired
    private PaymentJdbcRepository paymentRepository;

    @Autowired
    private PaymentReconciliationService reconciliationService;

    @Autowired
    private OutboxRelayProcessor outboxRelayProcessor;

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
        gatewayClient.overrideBaseUrl("http://127.0.0.1:" + port + "/sim-gateway");
        simGatewayControl.reset();
        testClock.setInstant(BASE_TIME);
        jdbcTemplate.execute("DELETE FROM outbox_event");
        jdbcTemplate.execute("DELETE FROM payment_refund");
        jdbcTemplate.execute("DELETE FROM payment");
        jdbcTemplate.execute("DELETE FROM sim_gateway_refund");
        jdbcTemplate.execute("DELETE FROM sim_gateway_charge");
    }

    @Test
    void fiftyConcurrentChargesProduceExactlyOneFinancialChargeAndOneOutboxEvent() throws Exception {
        final int concurrency = 50;
        UUID orderId = UUID.randomUUID();
        String idemKey = "pay-50-" + orderId;
        ChargePaymentRequest req = new ChargePaymentRequest(orderId, 8999L, "USD");
        double dupBefore = meterRegistry.get(PaymentMetrics.METRIC_DUPLICATE_PREVENTED).counter().count();

        CountDownLatch ready = new CountDownLatch(concurrency);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<ResponseEntity<String>>> futures = new ArrayList<>(concurrency);

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < concurrency; i++) {
                futures.add(executor.submit(() -> {
                    ready.countDown();
                    start.await(15, TimeUnit.SECONDS);
                    return postCharge(idemKey, req);
                }));
            }
            assertThat(ready.await(15, TimeUnit.SECONDS)).isTrue();
            start.countDown();

            int createdCount = 0;
            int replayOrAcceptedCount = 0;
            for (Future<ResponseEntity<String>> f : futures) {
                ResponseEntity<String> r = f.get(30, TimeUnit.SECONDS);
                if (r.getStatusCode() == HttpStatus.CREATED) {
                    createdCount++;
                } else if (r.getStatusCode() == HttpStatus.OK || r.getStatusCode() == HttpStatus.ACCEPTED) {
                    replayOrAcceptedCount++;
                } else {
                    throw new AssertionError("Unexpected status: " + r.getStatusCode() + " body=" + r.getBody());
                }
            }
            assertThat(createdCount).isEqualTo(1);
            assertThat(replayOrAcceptedCount).isEqualTo(concurrency - 1);
        }

        // Exactly 1 payment row, 1 actual gateway financial charge (http_attempts == 1), 1 PaymentCaptured outbox row
        assertThat(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM payment", Integer.class)).isEqualTo(1);
        assertThat(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM sim_gateway_charge", Integer.class)).isEqualTo(1);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT http_attempts FROM sim_gateway_charge WHERE idempotency_key = ?", Integer.class, "charge:" + orderId))
                .isEqualTo(1);
        assertThat(meterRegistry.get(PaymentMetrics.METRIC_DUPLICATE_PREVENTED).counter().count() - dupBefore)
                .isEqualTo(concurrency - 1);

        // Relay outbox event to Kafka payment.events.v1
        assertThat(outboxRelayProcessor.publishNextBatch()).isEqualTo(1);
        List<ConsumerRecord<String, String>> records = consumeRecords("payment.events.v1", 1);
        ConsumerRecord<String, String> match = records.stream()
                .filter(r -> orderId.toString().equals(r.key()))
                .findFirst()
                .orElseThrow();
        assertThat(header(match, "eventType")).isEqualTo("PaymentCaptured");
    }

    @Test
    void timeoutRecoveryAndAbandonedInitiatedCrashRecoveryResolveCleanlyWithoutDoubleCharging() throws Exception {
        // 1. Timeout recovery (CHARGE_BEFORE_TIMEOUT -> UNKNOWN -> reconciled CAPTURED)
        UUID timeoutOrder = UUID.randomUUID();
        String timeoutGwKey = "charge:" + timeoutOrder;
        simGatewayControl.programOutcomes(timeoutGwKey, SimOutcomeMode.CHARGE_BEFORE_TIMEOUT);

        ResponseEntity<String> timeoutResp = postCharge("idem-to-" + timeoutOrder,
                new ChargePaymentRequest(timeoutOrder, 5500L, "USD"));
        assertThat(timeoutResp.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(objectMapper.readTree(timeoutResp.getBody()).path("status").asText()).isEqualTo("UNKNOWN");
        assertThat(meterRegistry.get(PaymentMetrics.METRIC_UNKNOWN_PENDING).gauge().value()).isEqualTo(1.0);
        assertThat(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM outbox_event", Integer.class)).isZero();

        // Advance clock past lease so reconciler picks up UNKNOWN
        testClock.advance(Duration.ofSeconds(35));
        ReconciliationSummary summary1 = reconciliationService.reconcileDue();
        assertThat(summary1.paymentsResolved()).isEqualTo(1);
        assertThat(meterRegistry.get(PaymentMetrics.METRIC_UNKNOWN_PENDING).gauge().value()).isZero();

        ResponseEntity<String> afterReconcile = getPayment(timeoutOrder);
        assertThat(objectMapper.readTree(afterReconcile.getBody()).path("status").asText()).isEqualTo("CAPTURED");
        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_event WHERE aggregate_id = ? AND event_type = 'PaymentCaptured'",
                Integer.class, timeoutOrder)).isEqualTo(1);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM sim_gateway_charge WHERE idempotency_key = ?", Integer.class, timeoutGwKey))
                .isEqualTo(1);

        // 2. Crash recovery (abandoned INITIATED row whose charge already committed in gateway)
        UUID crashOrder = UUID.randomUUID();
        String crashGwKey = "charge:" + crashOrder;
        simGatewayService.charge(crashGwKey, new SimChargeRequest(crashOrder, 4200L, "USD"));
        paymentRepository.insertInitiatedPayment(
                UUID.randomUUID(), crashOrder, 4200L, "USD", crashGwKey,
                "idem-crash-" + crashOrder, "a".repeat(64), testClock.instant()
        );

        // Not stale yet at +10s
        testClock.advance(Duration.ofSeconds(10));
        assertThat(reconciliationService.reconcileDue().paymentsResolved()).isZero();

        // Stale past 30s -> reconciler recovers INITIATED -> CAPTURED
        testClock.advance(Duration.ofSeconds(25));
        assertThat(reconciliationService.reconcileDue().paymentsResolved()).isEqualTo(1);
        assertThat(objectMapper.readTree(getPayment(crashOrder).getBody()).path("status").asText()).isEqualTo("CAPTURED");
        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_event WHERE aggregate_id = ? AND event_type = 'PaymentCaptured'",
                Integer.class, crashOrder)).isEqualTo(1);
    }

    @Test
    void finalDeclineNeverRetriesGatewayAndPayloadConflictsReturn409() throws Exception {
        // Definitive decline
        UUID declineOrder = UUID.randomUUID();
        simGatewayControl.programOutcomes("charge:" + declineOrder, SimOutcomeMode.DECLINE);

        ResponseEntity<String> declined = postCharge("idem-dec-" + declineOrder,
                new ChargePaymentRequest(declineOrder, 2500L, "USD"));
        assertThat(declined.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(objectMapper.readTree(declined.getBody()).path("status").asText()).isEqualTo("DECLINED");

        // Replay returns stored DECLINED without calling gateway again (http_attempts remains 1)
        ResponseEntity<String> replayDeclined = postCharge("idem-dec-" + declineOrder,
                new ChargePaymentRequest(declineOrder, 2500L, "USD"));
        assertThat(replayDeclined.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(objectMapper.readTree(replayDeclined.getBody()).path("status").asText()).isEqualTo("DECLINED");
        assertThat(jdbcTemplate.queryForObject(
                "SELECT http_attempts FROM sim_gateway_charge WHERE idempotency_key = ?",
                Integer.class, "charge:" + declineOrder)).isEqualTo(1);

        // Payload conflict: same Idempotency-Key with different amount -> 409 IDEMPOTENCY_CONFLICT
        ResponseEntity<String> amountConflict = postCharge("idem-dec-" + declineOrder,
                new ChargePaymentRequest(declineOrder, 9999L, "USD"));
        assertThat(amountConflict.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(objectMapper.readTree(amountConflict.getBody()).path("errorCode").asText())
                .isEqualTo("IDEMPOTENCY_CONFLICT");

        // Same orderId with different Idempotency-Key -> 409 ORDER_PAYMENT_ALREADY_EXISTS
        ResponseEntity<String> orderConflict = postCharge("idem-different-key",
                new ChargePaymentRequest(declineOrder, 2500L, "USD"));
        assertThat(orderConflict.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(objectMapper.readTree(orderConflict.getBody()).path("errorCode").asText())
                .isEqualTo("ORDER_PAYMENT_ALREADY_EXISTS");
    }

    @Test
    void concurrentReconciliationResolvesUnknownPaymentsOnceAndRecoversUncertainRefunds() throws Exception {
        // Create 8 UNKNOWN payments (all actually captured at gateway via CHARGE_BEFORE_TIMEOUT)
        final int unknownCount = 8;
        for (int i = 0; i < unknownCount; i++) {
            UUID oid = UUID.randomUUID();
            simGatewayControl.programOutcomes("charge:" + oid, SimOutcomeMode.CHARGE_BEFORE_TIMEOUT);
            ResponseEntity<String> resp = postCharge("idem-unk-" + i, new ChargePaymentRequest(oid, 1200L, "USD"));
            assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        }
        assertThat(meterRegistry.get(PaymentMetrics.METRIC_UNKNOWN_PENDING).gauge().value()).isEqualTo(unknownCount);

        testClock.advance(Duration.ofSeconds(35));

        // 4 concurrent virtual-thread reconciliation workers sweeping batches of 2
        CountDownLatch ready = new CountDownLatch(4);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger totalResolved = new AtomicInteger();

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>();
            for (int w = 0; w < 4; w++) {
                futures.add(executor.submit(() -> {
                    ready.countDown();
                    start.await(10, TimeUnit.SECONDS);
                    while (true) {
                        int n = reconciliationService.reconcilePaymentBatch(2);
                        totalResolved.addAndGet(n);
                        if (n == 0) {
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

        assertThat(totalResolved.get()).isEqualTo(unknownCount);
        assertThat(meterRegistry.get(PaymentMetrics.METRIC_UNKNOWN_PENDING).gauge().value()).isZero();
        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_event WHERE event_type = 'PaymentCaptured'", Integer.class))
                .isEqualTo(unknownCount);

        // Uncertain refund recovery + repeated refunds produce exactly 1 financial refund
        UUID refundOrder = UUID.randomUUID();
        ResponseEntity<String> captured = postCharge("idem-for-ref", new ChargePaymentRequest(refundOrder, 3300L, "USD"));
        assertThat(captured.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        UUID paymentId = UUID.fromString(objectMapper.readTree(captured.getBody()).path("id").asText());

        simGatewayControl.programOutcomes("refund:" + paymentId, SimOutcomeMode.CHARGE_BEFORE_TIMEOUT);
        ResponseEntity<String> uncertainRefund = postRefund(refundOrder, "refund-key-1");
        assertThat(uncertainRefund.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(objectMapper.readTree(uncertainRefund.getBody()).path("status").asText()).isEqualTo("UNKNOWN");

        testClock.advance(Duration.ofSeconds(35));
        ReconciliationSummary refSummary = reconciliationService.reconcileDue();
        assertThat(refSummary.refundsResolved()).isEqualTo(1);
        assertThat(objectMapper.readTree(getPayment(refundOrder).getBody()).path("status").asText()).isEqualTo("REFUNDED");

        // Repeated refund call replays 200 OK with exact 1 financial refund in sim_gateway_refund
        ResponseEntity<String> repeatedRefund = postRefund(refundOrder, "refund-key-1");
        assertThat(repeatedRefund.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(objectMapper.readTree(repeatedRefund.getBody()).path("status").asText()).isEqualTo("COMPLETED");
        assertThat(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM sim_gateway_refund", Integer.class)).isEqualTo(1);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_event WHERE aggregate_id = ? AND event_type = 'PaymentRefunded'",
                Integer.class, refundOrder)).isEqualTo(1);

        // Verify all required Prometheus metrics are exposed
        ResponseEntity<String> prom = restTemplate.getForEntity("/actuator/prometheus", String.class);
        assertThat(prom.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(prom.getBody()).contains("payment_charges_total");
        assertThat(prom.getBody()).contains("payment_duplicate_prevented_total");
        assertThat(prom.getBody()).contains("payment_reconciliation_outcomes_total");
        assertThat(prom.getBody()).contains("payment_unknown_pending");
        assertThat(prom.getBody()).contains("outbox_pending_events");
    }

    private ResponseEntity<String> postCharge(String idempotencyKey, ChargePaymentRequest request) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set(PaymentController.IDEMPOTENCY_KEY_HEADER, idempotencyKey);
        return restTemplate.exchange(
                "/payments", HttpMethod.POST, new HttpEntity<>(request, headers), String.class);
    }

    private ResponseEntity<String> postRefund(UUID orderId, String idempotencyKey) {
        HttpHeaders headers = new HttpHeaders();
        headers.set(PaymentController.IDEMPOTENCY_KEY_HEADER, idempotencyKey);
        return restTemplate.exchange(
                "/payments/orders/" + orderId + "/refund", HttpMethod.POST, new HttpEntity<>(headers), String.class);
    }

    private ResponseEntity<String> getPayment(UUID orderId) {
        return restTemplate.getForEntity("/payments/orders/" + orderId, String.class);
    }

    private List<ConsumerRecord<String, String>> consumeRecords(String topic, int minCount) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "payment-it-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        List<ConsumerRecord<String, String>> collected = new ArrayList<>();
        long deadline = System.currentTimeMillis() + 15_000L;
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            while (collected.size() < minCount && System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> polled = consumer.poll(Duration.ofMillis(250));
                polled.forEach(collected::add);
            }
        }
        return collected;
    }

    private static String header(ConsumerRecord<String, String> record, String key) {
        return new String(record.headers().lastHeader(key).value(), StandardCharsets.UTF_8);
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
