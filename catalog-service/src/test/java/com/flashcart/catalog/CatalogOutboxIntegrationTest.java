package com.flashcart.catalog;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.catalog.api.dto.CategoryResponse;
import com.flashcart.catalog.api.dto.CreateCategoryRequest;
import com.flashcart.catalog.api.dto.CreateProductRequest;
import com.flashcart.catalog.api.dto.ProductResponse;
import com.flashcart.catalog.api.dto.UpdateProductRequest;
import com.flashcart.catalog.domain.OutboxEventEntity;
import com.flashcart.catalog.outbox.OutboxMetrics;
import com.flashcart.catalog.outbox.OutboxProperties;
import com.flashcart.catalog.outbox.OutboxRelayScheduler;
import com.flashcart.catalog.repository.OutboxEventRepository;
import com.flashcart.common.event.EventEnvelope;
import com.flashcart.common.event.catalog.CatalogEventContract;
import com.flashcart.common.event.catalog.ProductEventPayload;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.ApplicationContext;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;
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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@TestPropertySource(properties = {
        "flashcart.outbox.relay.enabled=true",
        "flashcart.outbox.relay.poll-interval-ms=200",
        "flashcart.outbox.topic.auto-create=true",
        "spring.kafka.admin.auto-create=true"
})
@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class CatalogOutboxIntegrationTest {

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
    private final OutboxProperties outboxProperties;
    private final MeterRegistry meterRegistry;
    private final ObjectMapper objectMapper;
    private final ApplicationContext applicationContext;

    @Autowired
    CatalogOutboxIntegrationTest(
            TestRestTemplate restTemplate,
            JdbcTemplate jdbcTemplate,
            OutboxEventRepository outboxEventRepository,
            OutboxProperties outboxProperties,
            MeterRegistry meterRegistry,
            ObjectMapper objectMapper,
            ApplicationContext applicationContext
    ) {
        this.restTemplate = restTemplate;
        this.jdbcTemplate = jdbcTemplate;
        this.outboxEventRepository = outboxEventRepository;
        this.outboxProperties = outboxProperties;
        this.meterRegistry = meterRegistry;
        this.objectMapper = objectMapper;
        this.applicationContext = applicationContext;
    }

    @BeforeEach
    void cleanDatabase() {
        jdbcTemplate.execute("TRUNCATE TABLE outbox_event, product, category, idempotency_key RESTART IDENTITY CASCADE");
    }

    @Test
    void effectiveKafkaAndRelayConfigurationOverridesSurefireDefaultsAndUsesTestcontainers() {
        assertThat(outboxProperties.relay().enabled()).isTrue();
        assertThat(outboxProperties.relay().pollIntervalMs()).isEqualTo(200L);
        assertThat(outboxProperties.topic().autoCreate()).isTrue();
        assertThat(outboxProperties.topic().name()).isEqualTo(CatalogEventContract.TOPIC_PRODUCT_V1);
        assertThat(applicationContext.getBeansOfType(OutboxRelayScheduler.class)).hasSize(1);
        assertThat(applicationContext.getBeansOfType(NewTopic.class)).hasSize(1);
        assertThat(KAFKA.getBootstrapServers()).doesNotContain("9094");
        assertThat(POSTGRES.getJdbcUrl()).doesNotContain("5436");
    }

    @Test
    void productLifecycleEventsPublishToKafkaWithExactContractAndCommittedMetrics() throws Exception {
        double recordedCreatedBefore = counterValue(OutboxMetrics.METRIC_RECORDED, CatalogEventContract.EVENT_PRODUCT_CREATED);
        double recordedUpdatedBefore = counterValue(OutboxMetrics.METRIC_RECORDED, CatalogEventContract.EVENT_PRODUCT_UPDATED);
        double recordedDeactivatedBefore = counterValue(OutboxMetrics.METRIC_RECORDED, CatalogEventContract.EVENT_PRODUCT_DEACTIVATED);
        double publishedCreatedBefore = counterValue(OutboxMetrics.METRIC_PUBLISHED, CatalogEventContract.EVENT_PRODUCT_CREATED);
        double publishedUpdatedBefore = counterValue(OutboxMetrics.METRIC_PUBLISHED, CatalogEventContract.EVENT_PRODUCT_UPDATED);
        double publishedDeactivatedBefore = counterValue(OutboxMetrics.METRIC_PUBLISHED, CatalogEventContract.EVENT_PRODUCT_DEACTIVATED);

        UUID categoryId = createCategory("kafka-cat-1", "Keyboards");

        // 1. POST /products -> ProductCreated (version 0)
        CreateProductRequest createReq = new CreateProductRequest(
                "KAFKA-01", "Split Keyboard", "Ergonomic layout", 19900L, "USD", categoryId
        );
        ResponseEntity<ProductResponse> createResp = postJson("/products", "k-create-1", createReq, ProductResponse.class);
        assertThat(createResp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        UUID productId = createResp.getBody().id();

        // 2. PUT /products/{id} -> ProductUpdated (version 1)
        UpdateProductRequest updateReq = new UpdateProductRequest(
                "KAFKA-01", "Split Keyboard Pro", "Hot-swap switches", 22900L, "USD", categoryId, 0L
        );
        ResponseEntity<ProductResponse> updateResp = putJson("/products/" + productId, "k-update-1", updateReq, ProductResponse.class);
        assertThat(updateResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(updateResp.getBody().version()).isEqualTo(1L);

        // 3. DELETE /products/{id} -> ProductDeactivated (version 2)
        ResponseEntity<String> deleteResp = deleteWithKey("/products/" + productId, "k-delete-1", String.class);
        assertThat(deleteResp.getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);

        // Consume all 3 records for this productId from Kafka
        List<ConsumerRecord<String, String>> records = consumeRecordsForKey(productId.toString(), 3, POLL_TIMEOUT);
        assertThat(records).hasSize(3);

        // Wait until relay commits published_at for all 3 rows
        awaitCondition(() -> outboxEventRepository.countByPublishedAtIsNull() == 0L, POLL_TIMEOUT);

        List<OutboxEventEntity> dbEvents = outboxEventRepository.findByAggregateIdOrderByCreatedAtAscIdAsc(productId);
        assertThat(dbEvents).hasSize(3);
        assertThat(dbEvents).allSatisfy(e -> assertThat(e.getPublishedAt()).isNotNull());

        // Verify exact Kafka record contract, headers, JSON structure, stable eventId, and aggregateVersion
        assertEventRecord(records.get(0), dbEvents.get(0), productId, CatalogEventContract.EVENT_PRODUCT_CREATED, 0L, "ACTIVE", 19900L);
        assertEventRecord(records.get(1), dbEvents.get(1), productId, CatalogEventContract.EVENT_PRODUCT_UPDATED, 1L, "ACTIVE", 22900L);
        assertEventRecord(records.get(2), dbEvents.get(2), productId, CatalogEventContract.EVENT_PRODUCT_DEACTIVATED, 2L, "INACTIVE", 22900L);

        // Verify committed metric deltas and pending gauge
        assertThat(counterValue(OutboxMetrics.METRIC_RECORDED, CatalogEventContract.EVENT_PRODUCT_CREATED) - recordedCreatedBefore)
                .isEqualTo(1.0);
        assertThat(counterValue(OutboxMetrics.METRIC_RECORDED, CatalogEventContract.EVENT_PRODUCT_UPDATED) - recordedUpdatedBefore)
                .isEqualTo(1.0);
        assertThat(counterValue(OutboxMetrics.METRIC_RECORDED, CatalogEventContract.EVENT_PRODUCT_DEACTIVATED) - recordedDeactivatedBefore)
                .isEqualTo(1.0);

        assertThat(counterValue(OutboxMetrics.METRIC_PUBLISHED, CatalogEventContract.EVENT_PRODUCT_CREATED) - publishedCreatedBefore)
                .isEqualTo(1.0);
        assertThat(counterValue(OutboxMetrics.METRIC_PUBLISHED, CatalogEventContract.EVENT_PRODUCT_UPDATED) - publishedUpdatedBefore)
                .isEqualTo(1.0);
        assertThat(counterValue(OutboxMetrics.METRIC_PUBLISHED, CatalogEventContract.EVENT_PRODUCT_DEACTIVATED) - publishedDeactivatedBefore)
                .isEqualTo(1.0);

        assertThat(meterRegistry.get(OutboxMetrics.METRIC_PENDING).gauge().value()).isEqualTo(0.0);
    }

    @Test
    void replayNoOpRepeatedDeleteAndFailedMutationsPublishZeroAdditionalKafkaEvents() throws Exception {
        double publishedCreatedBefore = counterValue(OutboxMetrics.METRIC_PUBLISHED, CatalogEventContract.EVENT_PRODUCT_CREATED);
        double publishedUpdatedBefore = counterValue(OutboxMetrics.METRIC_PUBLISHED, CatalogEventContract.EVENT_PRODUCT_UPDATED);
        double publishedDeactivatedBefore = counterValue(OutboxMetrics.METRIC_PUBLISHED, CatalogEventContract.EVENT_PRODUCT_DEACTIVATED);

        UUID categoryId = createCategory("kafka-cat-2", "Audio");

        // Create (1 event) + replay (0)
        CreateProductRequest createReq = new CreateProductRequest("KAFKA-NOOP-1", "Headset", "Wired", 8900L, "USD", categoryId);
        UUID productId = postJson("/products", "kn-create-1", createReq, ProductResponse.class).getBody().id();
        assertThat(postJson("/products", "kn-create-1", createReq, ProductResponse.class).getStatusCode())
                .isEqualTo(HttpStatus.CREATED);

        // Update (1 event) + replay (0) + no-op PUT (0)
        UpdateProductRequest updateReq = new UpdateProductRequest("KAFKA-NOOP-1", "Headset Pro", "Wireless", 11900L, "USD", categoryId, 0L);
        assertThat(putJson("/products/" + productId, "kn-upd-1", updateReq, ProductResponse.class).getStatusCode())
                .isEqualTo(HttpStatus.OK);
        assertThat(putJson("/products/" + productId, "kn-upd-1", updateReq, ProductResponse.class).getStatusCode())
                .isEqualTo(HttpStatus.OK);
        UpdateProductRequest noOpReq = new UpdateProductRequest("  kafka-noop-1  ", "  Headset Pro  ", "Wireless", 11900L, "usd", categoryId, 1L);
        assertThat(putJson("/products/" + productId, "kn-noop-1", noOpReq, ProductResponse.class).getStatusCode())
                .isEqualTo(HttpStatus.OK);

        // Failed mutations (validation 400, duplicate SKU 409, stale version 409 -> 0 events)
        assertThat(postJson("/products", "kn-bad-val",
                new CreateProductRequest(" ", "", "", -5L, "USD", categoryId), JsonNode.class).getStatusCode())
                .isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(postJson("/products", "kn-dup-sku", createReq, JsonNode.class).getStatusCode())
                .isEqualTo(HttpStatus.CONFLICT);
        assertThat(putJson("/products/" + productId, "kn-stale", updateReq, JsonNode.class).getStatusCode())
                .isEqualTo(HttpStatus.CONFLICT);

        // Soft delete (1 event) + replay (0) + repeated delete with new key (0)
        assertThat(deleteWithKey("/products/" + productId, "kn-del-1", String.class).getStatusCode())
                .isEqualTo(HttpStatus.NO_CONTENT);
        assertThat(deleteWithKey("/products/" + productId, "kn-del-1", String.class).getStatusCode())
                .isEqualTo(HttpStatus.NO_CONTENT);
        assertThat(deleteWithKey("/products/" + productId, "kn-del-2", String.class).getStatusCode())
                .isEqualTo(HttpStatus.NO_CONTENT);

        List<ConsumerRecord<String, String>> records = consumeRecordsForKey(productId.toString(), 3, POLL_TIMEOUT);
        awaitCondition(() -> outboxEventRepository.countByPublishedAtIsNull() == 0L, POLL_TIMEOUT);

        // Confirm exactly 3 DB rows and no stray 4th Kafka record
        assertThat(outboxEventRepository.findByAggregateIdOrderByCreatedAtAscIdAsc(productId)).hasSize(3);
        assertThat(records).hasSize(3);
        assertThat(consumeRecordsForKey(productId.toString(), 4, Duration.ofMillis(800))).hasSize(3);

        assertThat(counterValue(OutboxMetrics.METRIC_PUBLISHED, CatalogEventContract.EVENT_PRODUCT_CREATED) - publishedCreatedBefore)
                .isEqualTo(1.0);
        assertThat(counterValue(OutboxMetrics.METRIC_PUBLISHED, CatalogEventContract.EVENT_PRODUCT_UPDATED) - publishedUpdatedBefore)
                .isEqualTo(1.0);
        assertThat(counterValue(OutboxMetrics.METRIC_PUBLISHED, CatalogEventContract.EVENT_PRODUCT_DEACTIVATED) - publishedDeactivatedBefore)
                .isEqualTo(1.0);
    }

    private void assertEventRecord(
            ConsumerRecord<String, String> record,
            OutboxEventEntity dbEvent,
            UUID productId,
            String expectedType,
            long expectedVersion,
            String expectedStatus,
            long expectedPriceCents
    ) throws Exception {
        assertThat(record.topic()).isEqualTo(CatalogEventContract.TOPIC_PRODUCT_V1);
        assertThat(record.key()).isEqualTo(productId.toString());
        assertThat(headerValue(record, "eventId")).isEqualTo(dbEvent.getId().toString());
        assertThat(headerValue(record, "eventType")).isEqualTo(expectedType);
        assertThat(headerValue(record, "aggregateId")).isEqualTo(productId.toString());
        assertThat(headerValue(record, "schemaVersion")).isEqualTo(String.valueOf(CatalogEventContract.SCHEMA_VERSION_V1));
        assertThat(headerValue(record, "source")).isEqualTo(CatalogEventContract.SOURCE_CATALOG_SERVICE);

        JsonNode tree = objectMapper.readTree(record.value());
        assertThat(tree.isObject()).isTrue();

        EventEnvelope<ProductEventPayload> envelope = objectMapper.readValue(record.value(), new TypeReference<>() {});
        assertThat(envelope.eventId()).isEqualTo(dbEvent.getId());
        assertThat(envelope.eventType()).isEqualTo(expectedType);
        assertThat(envelope.source()).isEqualTo(CatalogEventContract.SOURCE_CATALOG_SERVICE);
        assertThat(envelope.occurredAt()).isNotNull();
        assertThat(envelope.payload().schemaVersion()).isEqualTo(CatalogEventContract.SCHEMA_VERSION_V1);
        assertThat(envelope.payload().aggregateId()).isEqualTo(productId);
        assertThat(envelope.payload().aggregateVersion()).isEqualTo(expectedVersion);
        assertThat(envelope.payload().product().id()).isEqualTo(productId);
        assertThat(envelope.payload().product().status()).isEqualTo(expectedStatus);
        assertThat(envelope.payload().product().priceCents()).isEqualTo(expectedPriceCents);
        assertThat(envelope.payload().product().version()).isEqualTo(expectedVersion);
        assertThat(envelope.payload().product().createdAt()).isNotNull();
        assertThat(envelope.payload().product().updatedAt()).isNotNull();
    }

    private List<ConsumerRecord<String, String>> consumeRecordsForKey(String key, int expectedCount, Duration timeout) {
        Map<String, Object> props = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "outbox-it-" + UUID.randomUUID(),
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

    private void awaitCondition(BooleanSupplier condition, Duration timeout) {
        Instant deadline = Instant.now().plus(timeout);
        while (!condition.getAsBoolean()) {
            if (Instant.now().isAfter(deadline)) {
                throw new AssertionError("Timed out waiting for condition after " + timeout);
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(50));
        }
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

    private <T> ResponseEntity<T> putJson(String path, String idempotencyKey, Object body, Class<T> responseType) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("Idempotency-Key", idempotencyKey);
        return restTemplate.exchange(path, HttpMethod.PUT, new HttpEntity<>(body, headers), responseType);
    }

    private <T> ResponseEntity<T> deleteWithKey(String path, String idempotencyKey, Class<T> responseType) {
        HttpHeaders headers = new HttpHeaders();
        headers.set("Idempotency-Key", idempotencyKey);
        return restTemplate.exchange(path, HttpMethod.DELETE, new HttpEntity<>(headers), responseType);
    }
}
