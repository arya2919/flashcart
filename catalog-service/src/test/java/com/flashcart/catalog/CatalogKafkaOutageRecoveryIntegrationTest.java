package com.flashcart.catalog;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.catalog.api.dto.CategoryResponse;
import com.flashcart.catalog.api.dto.CreateCategoryRequest;
import com.flashcart.catalog.api.dto.CreateProductRequest;
import com.flashcart.catalog.api.dto.ProductResponse;
import com.flashcart.catalog.domain.OutboxEventEntity;
import com.flashcart.catalog.outbox.OutboxMetrics;
import com.flashcart.catalog.outbox.OutboxRelayBatchProcessor;
import com.flashcart.catalog.repository.OutboxEventRepository;
import com.flashcart.common.event.EventEnvelope;
import com.flashcart.common.event.catalog.CatalogEventContract;
import com.flashcart.common.event.catalog.ProductEventPayload;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;
import org.springframework.web.client.RestTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@TestPropertySource(properties = {
        "flashcart.outbox.relay.enabled=false",
        "flashcart.outbox.relay.send-timeout-ms=1500",
        "flashcart.outbox.topic.auto-create=true",
        "spring.kafka.admin.auto-create=true",
        "spring.kafka.producer.properties.request.timeout.ms=1500",
        "spring.kafka.producer.properties.delivery.timeout.ms=3000",
        "spring.kafka.producer.properties.max.block.ms=1500"
})
@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class CatalogKafkaOutageRecoveryIntegrationTest {

    private static final Duration POLL_TIMEOUT = Duration.ofSeconds(15);

    @Container
    @ServiceConnection
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16.16-alpine");

    @Container
    @ServiceConnection
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.9.2");

    private final TestRestTemplate restTemplate;
    private final JdbcTemplate jdbcTemplate;
    private final OutboxEventRepository outboxEventRepository;
    private final OutboxRelayBatchProcessor batchProcessor;
    private final MeterRegistry meterRegistry;
    private final ObjectMapper objectMapper;

    @Autowired
    CatalogKafkaOutageRecoveryIntegrationTest(
            TestRestTemplate restTemplate,
            JdbcTemplate jdbcTemplate,
            OutboxEventRepository outboxEventRepository,
            OutboxRelayBatchProcessor batchProcessor,
            MeterRegistry meterRegistry,
            ObjectMapper objectMapper
    ) {
        this.restTemplate = restTemplate;
        this.jdbcTemplate = jdbcTemplate;
        this.outboxEventRepository = outboxEventRepository;
        this.batchProcessor = batchProcessor;
        this.meterRegistry = meterRegistry;
        this.objectMapper = objectMapper;
    }

    @BeforeEach
    void cleanDatabase() {
        jdbcTemplate.execute("TRUNCATE TABLE outbox_event, product, category, idempotency_key RESTART IDENTITY CASCADE");
    }

    @Test
    void catalogWritesSucceedDuringKafkaOutageAndPendingEventsPublishAfterRecovery() throws Exception {
        UUID categoryId = createCategory("outage-cat-1", "Networking");
        double failedBefore = counterValue(OutboxMetrics.METRIC_PUBLISH_FAILED, CatalogEventContract.EVENT_PRODUCT_CREATED);
        double publishedBefore = counterValue(OutboxMetrics.METRIC_PUBLISHED, CatalogEventContract.EVENT_PRODUCT_CREATED);

        UUID productId;
        UUID eventId;
        String storedPayload;

        // Pause the isolated Kafka Testcontainer to simulate genuine broker/network unavailability
        KAFKA.getDockerClient().pauseContainerCmd(KAFKA.getContainerId()).exec();
        try {
            // Valid product creation still succeeds with HTTP 201 while Kafka is unavailable
            CreateProductRequest createReq = new CreateProductRequest(
                    "OUTAGE-01", "Wi-Fi 7 Router", "Tri-band", 24900L, "USD", categoryId
            );
            ResponseEntity<ProductResponse> createResp = postJson(
                    "/products", "outage-prod-1", createReq, ProductResponse.class
            );
            assertThat(createResp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
            productId = createResp.getBody().id();

            List<OutboxEventEntity> pending = outboxEventRepository.findByAggregateIdOrderByCreatedAtAscIdAsc(productId);
            assertThat(pending).hasSize(1);
            eventId = pending.getFirst().getId();
            storedPayload = pending.getFirst().getPayload();
            assertThat(pending.getFirst().getPublishedAt()).isNull();

            // Relay attempt during outage fails cleanly, leaves published_at NULL, and increments failure counter
            int publishedDuringOutage = batchProcessor.publishNextBatch();
            assertThat(publishedDuringOutage).isZero();
            assertThat(outboxEventRepository.findById(eventId).orElseThrow().getPublishedAt()).isNull();
            assertThat(counterValue(OutboxMetrics.METRIC_PUBLISH_FAILED, CatalogEventContract.EVENT_PRODUCT_CREATED) - failedBefore)
                    .isEqualTo(1.0);
        } finally {
            KAFKA.getDockerClient().unpauseContainerCmd(KAFKA.getContainerId()).exec();
        }

        // After connectivity recovers, relay publishes the exact same pending event and commits published_at
        int publishedAfterRecovery = batchProcessor.publishNextBatch();
        assertThat(publishedAfterRecovery).isEqualTo(1);

        OutboxEventEntity afterRecovery = outboxEventRepository.findById(eventId).orElseThrow();
        assertThat(afterRecovery.getPublishedAt()).isNotNull();
        assertThat(afterRecovery.getPayload()).isEqualTo(storedPayload);
        assertThat(counterValue(OutboxMetrics.METRIC_PUBLISHED, CatalogEventContract.EVENT_PRODUCT_CREATED) - publishedBefore)
                .isEqualTo(1.0);

        List<ConsumerRecord<String, String>> consumed = consumeRecordsForKey(productId.toString(), 1, POLL_TIMEOUT);
        assertThat(consumed).hasSize(1);
        assertThat(headerValue(consumed.getFirst(), "eventId")).isEqualTo(eventId.toString());
        EventEnvelope<ProductEventPayload> envelope = objectMapper.readValue(
                consumed.getFirst().value(), new TypeReference<>() {}
        );
        assertThat(envelope.eventId()).isEqualTo(eventId);
        assertThat(envelope.payload().product().sku()).isEqualTo("OUTAGE-01");
    }

    @Test
    void applicationStartsCleanlyAndServesWritesWhenKafkaIsUnavailableAtBoot() {
        try (ConfigurableApplicationContext offlineCtx = new SpringApplicationBuilder(CatalogServiceApplication.class)
                .run(
                        "--server.port=0",
                        "--spring.datasource.url=" + POSTGRES.getJdbcUrl(),
                        "--spring.datasource.username=" + POSTGRES.getUsername(),
                        "--spring.datasource.password=" + POSTGRES.getPassword(),
                        "--spring.kafka.bootstrap-servers=127.0.0.1:19099",
                        "--spring.kafka.admin.fail-fast=false",
                        "--spring.kafka.admin.auto-create=true",
                        "--flashcart.outbox.topic.auto-create=true",
                        "--flashcart.outbox.relay.enabled=false"
                )) {
            String port = offlineCtx.getEnvironment().getProperty("local.server.port");
            assertThat(port).isNotBlank();

            RestTemplate client = new RestTemplate();
            HttpHeaders catHeaders = new HttpHeaders();
            catHeaders.setContentType(MediaType.APPLICATION_JSON);
            catHeaders.set("Idempotency-Key", "boot-offline-cat-1");
            ResponseEntity<CategoryResponse> catResp = client.exchange(
                    "http://127.0.0.1:" + port + "/categories",
                    HttpMethod.POST,
                    new HttpEntity<>(new CreateCategoryRequest("OfflineBootCat", null), catHeaders),
                    CategoryResponse.class
            );
            assertThat(catResp.getStatusCode()).isEqualTo(HttpStatus.CREATED);

            HttpHeaders prodHeaders = new HttpHeaders();
            prodHeaders.setContentType(MediaType.APPLICATION_JSON);
            prodHeaders.set("Idempotency-Key", "boot-offline-prod-1");
            ResponseEntity<ProductResponse> prodResp = client.exchange(
                    "http://127.0.0.1:" + port + "/products",
                    HttpMethod.POST,
                    new HttpEntity<>(
                            new CreateProductRequest("OFFLINE-01", "Offline Item", "", 5000L, "USD", catResp.getBody().id()),
                            prodHeaders
                    ),
                    ProductResponse.class
            );
            assertThat(prodResp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
            UUID productId = prodResp.getBody().id();

            List<OutboxEventEntity> pending = outboxEventRepository.findByAggregateIdOrderByCreatedAtAscIdAsc(productId);
            assertThat(pending).hasSize(1);
            assertThat(pending.getFirst().getPublishedAt()).isNull();
        }
    }

    private List<ConsumerRecord<String, String>> consumeRecordsForKey(String key, int expectedCount, Duration timeout) {
        Map<String, Object> props = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "outbox-outage-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class
        );
        List<ConsumerRecord<String, String>> matched = new ArrayList<>();
        Instant deadline = Instant.now().plus(timeout);
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(CatalogEventContract.TOPIC_PRODUCT_V1));
            while (matched.size() < expectedCount && Instant.now().isBefore(deadline)) {
                ConsumerRecords<String, String> polled = consumer.poll(Duration.ofMillis(200));
                for (ConsumerRecord<String, String> rec : polled) {
                    if (key.equals(rec.key())) {
                        matched.add(rec);
                    }
                }
            }
        }
        return matched;
    }

    private double counterValue(String name, String eventType) {
        Counter counter = meterRegistry.find(name).tag("eventType", eventType).counter();
        return counter != null ? counter.count() : 0.0;
    }

    private String headerValue(ConsumerRecord<String, String> record, String key) {
        return new String(record.headers().lastHeader(key).value(), StandardCharsets.UTF_8);
    }

    private UUID createCategory(String key, String name) {
        ResponseEntity<CategoryResponse> resp = postJson(
                "/categories", key, new CreateCategoryRequest(name, null), CategoryResponse.class
        );
        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        return resp.getBody().id();
    }

    private <T> ResponseEntity<T> postJson(String path, String idempotencyKey, Object body, Class<T> responseType) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("Idempotency-Key", idempotencyKey);
        return restTemplate.exchange(path, HttpMethod.POST, new HttpEntity<>(body, headers), responseType);
    }
}
