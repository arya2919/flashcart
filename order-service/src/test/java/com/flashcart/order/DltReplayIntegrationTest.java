package com.flashcart.order;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.common.event.saga.SagaContract;
import com.flashcart.common.event.saga.SagaMessage;
import com.flashcart.common.event.saga.SagaPayloads.InventoryReservedReply;
import com.flashcart.order.api.dto.CreateOrderItemRequest;
import com.flashcart.order.api.dto.CreateOrderRequest;
import com.flashcart.order.api.dto.OrderResponse;
import com.flashcart.order.dlt.DltReplayDtos.DltReplayJobResponse;
import com.flashcart.order.dlt.DltReplayDtos.DltReplayRequest;
import com.flashcart.order.saga.OrderSagaKafkaConfig;
import com.github.tomakehurst.wiremock.WireMockServer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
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
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "flashcart.order.admin.token=test-admin-secret-token",
                "flashcart.outbox.relay.enabled=false",
                "flashcart.order.saga.watchdog-enabled=false",
                "flashcart.messaging.retry.max-retries=1",
                "flashcart.messaging.retry.initial-interval-ms=100",
                "flashcart.messaging.retry.max-interval-ms=100"
        }
)
@Testcontainers
class DltReplayIntegrationTest {

    private static final String ADMIN_TOKEN = "test-admin-secret-token";

    @Container
    @ServiceConnection
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16.16-alpine");

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("apache/kafka:3.9.2"));

    private static WireMockServer wireMock;

    @BeforeAll
    static void startWireMock() {
        wireMock = new WireMockServer(wireMockConfig().dynamicPort());
        wireMock.start();
    }

    @AfterAll
    static void stopWireMock() {
        if (wireMock != null) {
            wireMock.stop();
        }
    }

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("flashcart.order.catalog.base-url", () -> "http://127.0.0.1:" + wireMock.port());
    }

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    @BeforeEach
    void setUp() {
        wireMock.resetAll();
        jdbcTemplate.execute("DELETE FROM dlt_replay_audit_item");
        jdbcTemplate.execute("DELETE FROM dlt_replay_audit");
        jdbcTemplate.execute("DELETE FROM saga_inbox");
        jdbcTemplate.execute("DELETE FROM saga_state");
        jdbcTemplate.execute("DELETE FROM outbox_event");
        jdbcTemplate.execute("DELETE FROM order_idempotency");
        jdbcTemplate.execute("DELETE FROM order_status_history");
        jdbcTemplate.execute("DELETE FROM order_item");
        jdbcTemplate.execute("DELETE FROM orders");
    }

    @Test
    void enforcesFailClosedAuthAllowlistDryRunPoisonRecoveryAndExactlyOnceRepeatedReplay() throws Exception {
        // 1. Unauthorized without token or with invalid token
        ResponseEntity<String> missingTokenResp = postReplay(null, "ops", new DltReplayRequest(
                OrderSagaKafkaConfig.TOPIC_ORDER_SAGA_REPLIES_DLT, null, null, null, 10, true, 50, "check"
        ), String.class);
        assertThat(missingTokenResp.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);

        ResponseEntity<String> wrongTokenResp = postReplay("wrong-token", "ops", new DltReplayRequest(
                OrderSagaKafkaConfig.TOPIC_ORDER_SAGA_REPLIES_DLT, null, null, null, 10, true, 50, "check"
        ), String.class);
        assertThat(wrongTokenResp.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);

        // 2. Non-allowlisted topic rejected with 400
        ResponseEntity<String> badTopicResp = postReplay(ADMIN_TOKEN, "ops", new DltReplayRequest(
                "arbitrary.unlisted.topic", null, null, null, 10, true, 50, "bad"
        ), String.class);
        assertThat(badTopicResp.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);

        // 3. Create a real order in WAITING_INVENTORY
        UUID productId = UUID.randomUUID();
        stubProduct(productId, "DLT-SKU-1", "Replay Widget", 2500L, "USD");
        HttpHeaders orderHeaders = new HttpHeaders();
        orderHeaders.setContentType(MediaType.APPLICATION_JSON);
        orderHeaders.set("X-User-Id", "dlt-test-user");
        orderHeaders.set("Idempotency-Key", "dlt-order-" + UUID.randomUUID());

        ResponseEntity<OrderResponse> orderResp = restTemplate.exchange(
                "/orders",
                HttpMethod.POST,
                new HttpEntity<>(new CreateOrderRequest("USD", List.of(new CreateOrderItemRequest(productId, 1, 2500L))), orderHeaders),
                OrderResponse.class
        );
        assertThat(orderResp.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        UUID orderId = orderResp.getBody().id();
        UUID correlationId = jdbcTemplate.queryForObject(
                "SELECT correlation_id FROM saga_state WHERE order_id = ?", UUID.class, orderId
        );

        // 4. Place a recoverable InventoryReserved reply into order.saga.replies.v1.DLT
        UUID replyMessageId = UUID.randomUUID();
        SagaMessage<InventoryReservedReply> replyMsg = new SagaMessage<>(
                replyMessageId,
                orderId,
                correlationId,
                UUID.randomUUID(),
                "reserve:" + orderId,
                SagaContract.EVT_INVENTORY_RESERVED,
                SagaContract.SCHEMA_VERSION_V1,
                "inventory-service",
                Instant.now(),
                new InventoryReservedReply(orderId, Instant.now().plusSeconds(900))
        );
        String replyJson = objectMapper.writeValueAsString(replyMsg);
        ProducerRecord<String, String> dltRecord = new ProducerRecord<>(
                OrderSagaKafkaConfig.TOPIC_ORDER_SAGA_REPLIES_DLT,
                orderId.toString(),
                replyJson
        );
        dltRecord.headers().add(new RecordHeader("eventId", replyMessageId.toString().getBytes(StandardCharsets.UTF_8)));
        dltRecord.headers().add(new RecordHeader("dlt-original-topic", SagaContract.TOPIC_INVENTORY_EVENTS_V1.getBytes(StandardCharsets.UTF_8)));
        dltRecord.headers().add(new RecordHeader("dlt-exception-message", "simulated earlier failure".getBytes(StandardCharsets.UTF_8)));
        var sendMeta = kafkaTemplate.send(dltRecord).get().getRecordMetadata();

        // 5. Dry-run preview returns exact partition/offset/messageId without advancing order state
        ResponseEntity<DltReplayJobResponse> dryRunResp = postReplay(ADMIN_TOKEN, "ops-dry", new DltReplayRequest(
                OrderSagaKafkaConfig.TOPIC_ORDER_SAGA_REPLIES_DLT,
                sendMeta.partition(),
                sendMeta.offset(),
                sendMeta.offset(),
                10,
                true,
                50,
                "preview before replay"
        ), DltReplayJobResponse.class);
        assertThat(dryRunResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        DltReplayJobResponse dryRunJob = dryRunResp.getBody();
        assertThat(dryRunJob).isNotNull();
        assertThat(dryRunJob.status()).isEqualTo("DRY_RUN");
        assertThat(dryRunJob.selectedCount()).isEqualTo(1);
        assertThat(dryRunJob.replayedCount()).isEqualTo(0);
        assertThat(dryRunJob.items().getFirst().outcome()).isEqualTo("PREVIEWED");
        assertThat(dryRunJob.items().getFirst().messageId()).isEqualTo(replyMessageId.toString());
        assertThat(jdbcTemplate.queryForObject("SELECT status FROM orders WHERE id = ?", String.class, orderId))
                .isEqualTo("PENDING");

        // 6. Execute replay #1 -> order-service consumes InventoryReserved and transitions to PAYMENT_PENDING
        ResponseEntity<DltReplayJobResponse> execResp1 = postReplay(ADMIN_TOKEN, "ops-exec", new DltReplayRequest(
                OrderSagaKafkaConfig.TOPIC_ORDER_SAGA_REPLIES_DLT,
                sendMeta.partition(),
                sendMeta.offset(),
                sendMeta.offset(),
                10,
                false,
                50,
                "recover reply"
        ), DltReplayJobResponse.class);
        assertThat(execResp1.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(execResp1.getBody().status()).isEqualTo("COMPLETED");
        assertThat(execResp1.getBody().replayedCount()).isEqualTo(1);

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(jdbcTemplate.queryForObject("SELECT status FROM orders WHERE id = ?", String.class, orderId))
                        .isEqualTo("PAYMENT_PENDING")
        );

        Integer chargeCmdsAfterFirst = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_event WHERE aggregate_id = ? AND event_type = ?",
                Integer.class, orderId, SagaContract.CMD_CHARGE_PAYMENT
        );
        Integer inboxRowsAfterFirst = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM saga_inbox WHERE message_id = ?", Integer.class, replyMessageId
        );
        assertThat(chargeCmdsAfterFirst).isEqualTo(1);
        assertThat(inboxRowsAfterFirst).isEqualTo(1);

        // 7. Execute replay #2 of exact same DLT offset -> DLT record still exists AND business effects remain exactly-once!
        ResponseEntity<DltReplayJobResponse> execResp2 = postReplay(ADMIN_TOKEN, "ops-repeat", new DltReplayRequest(
                OrderSagaKafkaConfig.TOPIC_ORDER_SAGA_REPLIES_DLT,
                sendMeta.partition(),
                sendMeta.offset(),
                sendMeta.offset(),
                10,
                false,
                50,
                "duplicate replay safety check"
        ), DltReplayJobResponse.class);
        assertThat(execResp2.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(execResp2.getBody().replayedCount()).isEqualTo(1);

        // Wait briefly for consumer to process duplicate and assert zero duplicate side effects
        Thread.sleep(1000L);
        Integer chargeCmdsAfterSecond = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_event WHERE aggregate_id = ? AND event_type = ?",
                Integer.class, orderId, SagaContract.CMD_CHARGE_PAYMENT
        );
        Integer inboxRowsAfterSecond = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM saga_inbox WHERE message_id = ?", Integer.class, replyMessageId
        );
        assertThat(chargeCmdsAfterSecond).isEqualTo(1);
        assertThat(inboxRowsAfterSecond).isEqualTo(1);

        // 8. Audit endpoint returns persisted job & item details
        HttpHeaders adminHeaders = new HttpHeaders();
        adminHeaders.set("X-Admin-Token", ADMIN_TOKEN);
        ResponseEntity<DltReplayJobResponse> fetchedJob = restTemplate.exchange(
                "/admin/dlt/replays/" + execResp1.getBody().jobId(),
                HttpMethod.GET,
                new HttpEntity<>(adminHeaders),
                DltReplayJobResponse.class
        );
        assertThat(fetchedJob.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(fetchedJob.getBody().actor()).isEqualTo("ops-exec");
        assertThat(fetchedJob.getBody().items()).hasSize(1);
        assertThat(fetchedJob.getBody().items().getFirst().outcome()).isEqualTo("PUBLISHED");
    }

    private <T> ResponseEntity<T> postReplay(String token, String actor, DltReplayRequest req, Class<T> responseType) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        if (token != null) {
            headers.set("X-Admin-Token", token);
        }
        if (actor != null) {
            headers.set("X-Admin-Actor", actor);
        }
        return restTemplate.exchange(
                "/admin/dlt/replay",
                HttpMethod.POST,
                new HttpEntity<>(req, headers),
                responseType
        );
    }

    private void stubProduct(UUID id, String sku, String name, long priceCents, String currency) {
        String body = """
                {
                  "id": "%s",
                  "sku": "%s",
                  "name": "%s",
                  "description": "Replay test product",
                  "priceCents": %d,
                  "currency": "%s",
                  "categoryId": "%s",
                  "status": "ACTIVE",
                  "version": 0,
                  "createdAt": "2026-01-01T00:00:00Z",
                  "updatedAt": "2026-01-01T00:00:00Z"
                }
                """.formatted(id, sku, name, priceCents, currency, UUID.randomUUID());
        wireMock.stubFor(get(urlEqualTo("/products/" + id))
                .willReturn(aResponse()
                        .withStatus(200)
                        .withHeader("Content-Type", "application/json")
                        .withBody(body)));
    }
}
