package com.flashcart.payment.gateway.sim;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.payment.gateway.sim.SimGatewayDtos.SimChargeRequest;
import com.flashcart.payment.gateway.sim.SimGatewayDtos.SimRefundRequest;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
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
import org.springframework.test.context.ActiveProfiles;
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

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "flashcart.payment.sim-gateway.min-latency-ms=0",
                "flashcart.payment.sim-gateway.max-latency-ms=0",
                "flashcart.payment.saga.enabled=false",
                "flashcart.payment.sim-gateway.timeout-response-delay-ms=0",
                "flashcart.outbox.relay.enabled=false",
                "flashcart.outbox.topic.auto-create=false",
                "flashcart.payment.reconciliation.enabled=false",
                "spring.datasource.hikari.maximum-pool-size=20"
        }
)
@ActiveProfiles("sim-gateway")
@AutoConfigureObservability
@Testcontainers
class SimGatewayIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16.16-alpine");

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private SimGatewayControl control;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private MeterRegistry meterRegistry;

    @Autowired
    private ObjectMapper objectMapper;

    @BeforeEach
    void setUp() {
        control.reset();
        jdbcTemplate.execute("DELETE FROM sim_gateway_refund");
        jdbcTemplate.execute("DELETE FROM sim_gateway_charge");
    }

    @Test
    void twentyConcurrentDuplicateChargesExecuteExactlyOneFinancialOperation() throws Exception {
        final int concurrency = 20;
        UUID orderId = UUID.randomUUID();
        String key = "charge:" + orderId;
        SimChargeRequest req = new SimChargeRequest(orderId, 4999L, "USD");

        double finBefore = financialCount("charge", "captured");
        double httpBefore = totalHttpCount("charge");

        CountDownLatch ready = new CountDownLatch(concurrency);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<ResponseEntity<String>>> futures = new ArrayList<>(concurrency);

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < concurrency; i++) {
                futures.add(executor.submit(() -> {
                    ready.countDown();
                    start.await(15, TimeUnit.SECONDS);
                    return postCharge(key, req);
                }));
            }
            assertThat(ready.await(15, TimeUnit.SECONDS)).isTrue();
            start.countDown();

            int createdCount = 0;
            int replayedCount = 0;
            String canonicalRef = null;

            for (Future<ResponseEntity<String>> f : futures) {
                ResponseEntity<String> resp = f.get(30, TimeUnit.SECONDS);
                if (resp.getStatusCode() == HttpStatus.CREATED) {
                    createdCount++;
                } else if (resp.getStatusCode() == HttpStatus.OK) {
                    replayedCount++;
                } else {
                    throw new AssertionError("Unexpected status: " + resp.getStatusCode() + " body=" + resp.getBody());
                }
                JsonNode json = objectMapper.readTree(resp.getBody());
                assertThat(json.path("status").asText()).isEqualTo("CAPTURED");
                String ref = json.path("gatewayRef").asText();
                if (canonicalRef == null) {
                    canonicalRef = ref;
                } else {
                    assertThat(ref).isEqualTo(canonicalRef);
                }
            }

            assertThat(createdCount).isEqualTo(1);
            assertThat(replayedCount).isEqualTo(concurrency - 1);
        }

        // Exactly 1 durable financial operation, 20 HTTP attempts tracked separately
        assertThat(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM sim_gateway_charge", Integer.class)).isEqualTo(1);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT http_attempts FROM sim_gateway_charge WHERE idempotency_key = ?", Integer.class, key))
                .isEqualTo(concurrency);
        assertThat(financialCount("charge", "captured") - finBefore).isEqualTo(1.0);
        assertThat(totalHttpCount("charge") - httpBefore).isEqualTo(concurrency);
    }

    @Test
    void detectsPayloadConflictsHandlesDeclineAndServerErrorCleanly() throws Exception {
        UUID orderId = UUID.randomUUID();
        String key = "charge:" + orderId;
        assertThat(postCharge(key, new SimChargeRequest(orderId, 1000L, "USD")).getStatusCode())
                .isEqualTo(HttpStatus.CREATED);

        // Same key with different amount -> 409 GATEWAY_IDEMPOTENCY_CONFLICT
        ResponseEntity<String> conflict = postCharge(key, new SimChargeRequest(orderId, 2000L, "USD"));
        assertThat(conflict.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(objectMapper.readTree(conflict.getBody()).path("errorCode").asText())
                .isEqualTo("GATEWAY_IDEMPOTENCY_CONFLICT");

        // DECLINE mode persists DECLINED durably
        UUID declinedOrder = UUID.randomUUID();
        String declineKey = "charge:" + declinedOrder;
        control.programOutcomes(declineKey, SimOutcomeMode.DECLINE);
        ResponseEntity<String> declined = postCharge(declineKey, new SimChargeRequest(declinedOrder, 1500L, "USD"));
        assertThat(declined.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(objectMapper.readTree(declined.getBody()).path("status").asText()).isEqualTo("DECLINED");

        // SERVER_ERROR returns 503 WITHOUT committing a row -> retry succeeds cleanly
        UUID errorOrder = UUID.randomUUID();
        String errorKey = "charge:" + errorOrder;
        control.programOutcomes(errorKey, SimOutcomeMode.SERVER_ERROR, SimOutcomeMode.SUCCESS);
        ResponseEntity<String> err503 = postCharge(errorKey, new SimChargeRequest(errorOrder, 3000L, "USD"));
        assertThat(err503.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(lookupCharge(errorKey).getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);

        ResponseEntity<String> retrySuccess = postCharge(errorKey, new SimChargeRequest(errorOrder, 3000L, "USD"));
        assertThat(retrySuccess.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(objectMapper.readTree(retrySuccess.getBody()).path("status").asText()).isEqualTo("CAPTURED");
    }

    @Test
    void chargeBeforeTimeoutCommitsDurablyBeforeDelayingHttpResponseAndReplaysSafely() throws Exception {
        UUID orderId = UUID.randomUUID();
        String key = "charge:" + orderId;
        SimChargeRequest req = new SimChargeRequest(orderId, 7500L, "USD");

        control.setTimeoutResponseDelayMs(400L);
        control.programOutcomes(key, SimOutcomeMode.CHARGE_BEFORE_TIMEOUT, SimOutcomeMode.SUCCESS);

        double finBefore = financialCount("charge", "captured");

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<ResponseEntity<String>> delayedFuture = executor.submit(() -> postCharge(key, req));

            // Poll status lookup WHILE the HTTP response is still delayed -> proves commit happened BEFORE delay!
            ResponseEntity<String> midFlightLookup = null;
            long deadline = System.currentTimeMillis() + 350L;
            while (System.currentTimeMillis() < deadline) {
                ResponseEntity<String> probe = lookupCharge(key);
                if (probe.getStatusCode() == HttpStatus.OK) {
                    midFlightLookup = probe;
                    break;
                }
                Thread.sleep(20L);
            }
            assertThat(midFlightLookup).isNotNull();
            assertThat(delayedFuture.isDone())
                    .as("Charge must already be durably committed while HTTP response is still delayed")
                    .isFalse();
            String committedRef = objectMapper.readTree(midFlightLookup.getBody()).path("gatewayRef").asText();
            assertThat(objectMapper.readTree(midFlightLookup.getBody()).path("status").asText()).isEqualTo("CAPTURED");

            // Delayed HTTP call eventually fails with 504 GATEWAY_TIMEOUT
            ResponseEntity<String> timeoutResp = delayedFuture.get(5, TimeUnit.SECONDS);
            assertThat(timeoutResp.getStatusCode()).isEqualTo(HttpStatus.GATEWAY_TIMEOUT);

            // Retrying with same key replays the exact committed charge (zero double-charge!)
            ResponseEntity<String> replay = postCharge(key, req);
            assertThat(replay.getStatusCode()).isEqualTo(HttpStatus.OK);
            JsonNode replayJson = objectMapper.readTree(replay.getBody());
            assertThat(replayJson.path("gatewayRef").asText()).isEqualTo(committedRef);
            assertThat(replayJson.path("httpAttempts").asInt()).isEqualTo(2);
            assertThat(financialCount("charge", "captured") - finBefore).isEqualTo(1.0);
        }
    }

    @Test
    void refundIdempotencyLostResponseAndRestartRecoveryWorkDurably() throws Exception {
        UUID orderId = UUID.randomUUID();
        String chargeKey = "charge:" + orderId;
        ResponseEntity<String> charged = postCharge(chargeKey, new SimChargeRequest(orderId, 6000L, "USD"));
        String chargeRef = objectMapper.readTree(charged.getBody()).path("gatewayRef").asText();

        // Lost-response refund: commits COMPLETED before 504 -> lookup finds it -> retry replays 200 OK
        String refundKey = "refund:" + chargeRef;
        SimRefundRequest refundReq = new SimRefundRequest(chargeRef, 6000L, "USD");
        control.programOutcomes(refundKey, SimOutcomeMode.CHARGE_BEFORE_TIMEOUT, SimOutcomeMode.SUCCESS);

        ResponseEntity<String> refundTimeout = postRefund(refundKey, refundReq);
        assertThat(refundTimeout.getStatusCode()).isEqualTo(HttpStatus.GATEWAY_TIMEOUT);

        ResponseEntity<String> refundLookup = lookupRefund(refundKey);
        assertThat(refundLookup.getStatusCode()).isEqualTo(HttpStatus.OK);
        String refundRef = objectMapper.readTree(refundLookup.getBody()).path("gatewayRefundRef").asText();
        assertThat(objectMapper.readTree(refundLookup.getBody()).path("status").asText()).isEqualTo("COMPLETED");

        // Simulate restart recovery: clear all in-memory state in SimGatewayControl
        control.reset();

        // After "restart", both charge and refund survive in PostgreSQL, replay idempotently, and reject conflicts
        ResponseEntity<String> chargeReplay = postCharge(chargeKey, new SimChargeRequest(orderId, 6000L, "USD"));
        assertThat(chargeReplay.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(objectMapper.readTree(chargeReplay.getBody()).path("gatewayRef").asText()).isEqualTo(chargeRef);

        ResponseEntity<String> refundReplay = postRefund(refundKey, refundReq);
        assertThat(refundReplay.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(objectMapper.readTree(refundReplay.getBody()).path("gatewayRefundRef").asText()).isEqualTo(refundRef);

        ResponseEntity<String> refundConflict = postRefund(refundKey, new SimRefundRequest(chargeRef, 5000L, "USD"));
        assertThat(refundConflict.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);

        // Verify configurable latency range (50..100ms) and Prometheus metrics
        control.setLatencyRangeMs(50, 100);
        long t0 = System.nanoTime();
        ResponseEntity<String> delayed = postCharge("charge:latency-test", new SimChargeRequest(UUID.randomUUID(), 500L, "USD"));
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
        assertThat(delayed.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(elapsedMs).isGreaterThanOrEqualTo(45L);

        ResponseEntity<String> prom = restTemplate.getForEntity("/actuator/prometheus", String.class);
        assertThat(prom.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(prom.getBody()).contains("sim_gateway_http_requests_total");
        assertThat(prom.getBody()).contains("sim_gateway_financial_operations_total");
    }

    private ResponseEntity<String> postCharge(String key, SimChargeRequest request) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set(SimGatewayController.IDEMPOTENCY_KEY_HEADER, key);
        return restTemplate.exchange(
                "/sim-gateway/charges", HttpMethod.POST, new HttpEntity<>(request, headers), String.class);
    }

    private ResponseEntity<String> lookupCharge(String key) {
        return restTemplate.getForEntity("/sim-gateway/charges/by-key/" + key, String.class);
    }

    private ResponseEntity<String> postRefund(String key, SimRefundRequest request) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set(SimGatewayController.IDEMPOTENCY_KEY_HEADER, key);
        return restTemplate.exchange(
                "/sim-gateway/refunds", HttpMethod.POST, new HttpEntity<>(request, headers), String.class);
    }

    private ResponseEntity<String> lookupRefund(String key) {
        return restTemplate.getForEntity("/sim-gateway/refunds/by-key/" + key, String.class);
    }

    private double financialCount(String operation, String status) {
        Counter c = meterRegistry.find(SimGatewayMetrics.METRIC_FINANCIAL_OPERATIONS)
                .tag("operation", operation)
                .tag("status", status)
                .counter();
        return c != null ? c.count() : 0.0;
    }

    private double totalHttpCount(String operation) {
        return meterRegistry.find(SimGatewayMetrics.METRIC_HTTP_REQUESTS)
                .tag("operation", operation)
                .counters()
                .stream()
                .mapToDouble(Counter::count)
                .sum();
    }
}
