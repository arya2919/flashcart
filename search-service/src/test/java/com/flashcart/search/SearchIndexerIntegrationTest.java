package com.flashcart.search;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.ElasticsearchException;
import co.elastic.clients.elasticsearch._types.Refresh;
import co.elastic.clients.elasticsearch._types.VersionType;
import co.elastic.clients.elasticsearch.core.GetResponse;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.common.event.EventEnvelope;
import com.flashcart.common.event.catalog.CatalogEventContract;
import com.flashcart.common.event.catalog.ProductEventPayload;
import com.flashcart.common.event.catalog.ProductSnapshot;
import com.flashcart.search.index.ElasticsearchIndexBootstrapper;
import com.flashcart.search.index.ProductDocument;
import com.flashcart.search.metrics.SearchIndexerMetrics;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.elasticsearch.client.ResponseException;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.elasticsearch.ElasticsearchContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureObservability
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class SearchIndexerIntegrationTest {

    private static final String TEST_TOPIC = "catalog.product.v1";
    private static final String TEST_DLT_TOPIC = "catalog.product.v1.dlt";

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", SearchTestContainers.KAFKA::getBootstrapServers);
        registry.add("spring.kafka.listener.auto-startup", () -> "true");
        registry.add("spring.kafka.admin.auto-create", () -> "true");
        registry.add("spring.kafka.consumer.group-id", () -> "search-indexer-it-" + UUID.randomUUID());
        registry.add("flashcart.search.elasticsearch.uris", () -> "http://" + SearchTestContainers.ELASTICSEARCH.getHttpHostAddress());
        registry.add("flashcart.search.bootstrap.enabled", () -> "true");
        registry.add("flashcart.search.kafka.topic", () -> TEST_TOPIC);
        registry.add("flashcart.search.kafka.dlt-topic", () -> TEST_DLT_TOPIC);
        registry.add("flashcart.search.kafka.recovery.enabled", () -> "true");
        registry.add("flashcart.search.kafka.retry.max-retries", () -> "3");
        registry.add("flashcart.search.kafka.retry.initial-interval-ms", () -> "100");
        registry.add("flashcart.search.kafka.retry.max-interval-ms", () -> "300");
    }

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private ElasticsearchClient elasticsearchClient;

    @Autowired
    private ElasticsearchIndexBootstrapper bootstrapper;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private MeterRegistry meterRegistry;

    @Autowired
    private TestRestTemplate restTemplate;

    @Test
    void bootstrapCreatesIndexAndAliasIdempotentlyAndPreservesExistingAlias() throws Exception {
        assertThat(bootstrapper.isReady()).isTrue();
        assertThat(elasticsearchClient.indices().exists(r -> r.index("products_v1")).value()).isTrue();
        assertThat(elasticsearchClient.indices().existsAlias(r -> r.name("products")).value()).isTrue();
        assertThat(bootstrapper.resolveWriteIndices()).containsExactly("products_v1");

        // Re-running bootstrap is idempotent
        bootstrapper.ensureIndexAndAliasReady();
        assertThat(bootstrapper.resolveWriteIndices()).containsExactly("products_v1");

        // Verify preserving existing alias when it already points to a newer index (products_v2)
        elasticsearchClient.indices().create(r -> r.index("products_v2"));
        elasticsearchClient.indices().updateAliases(r -> r
                .actions(a -> a.remove(rm -> rm.index("products_v1").alias("products")))
                .actions(a -> a.add(ad -> ad.index("products_v2").alias("products").isWriteIndex(true))));

        try {
            bootstrapper.resetReadiness();
            bootstrapper.ensureIndexAndAliasReady();
            assertThat(bootstrapper.resolveWriteIndices()).containsExactly("products_v2");
        } finally {
            // Restore alias to products_v1 for remaining tests
            elasticsearchClient.indices().updateAliases(r -> r
                    .actions(a -> a.remove(rm -> rm.index("products_v2").alias("products")))
                    .actions(a -> a.add(ad -> ad.index("products_v1").alias("products").isWriteIndex(true))));
            elasticsearchClient.indices().delete(r -> r.index("products_v2"));
            bootstrapper.resetReadiness();
            bootstrapper.ensureIndexAndAliasReady();
        }
    }

    @Test
    void verifiesExternalVersionConventionAgainstElasticsearch8174() throws Exception {
        UUID probeId = UUID.randomUUID();
        ProductDocument probeDoc = new ProductDocument(
                probeId, "VER-0", "Version Zero Probe", "Verifies ES 8.17.4 external versioning",
                1000L, "USD", UUID.randomUUID(), "ACTIVE", 0L, Instant.now(), Instant.now()
        );

        // Verify ES 8.17.4 runtime behavior for external version 0 vs >= 1:
        // In ES 8.17.4, external version=0 is accepted or rejected depending on engine validation;
        // our aggregateVersion + 1 convention guarantees strictly positive external versions (>= 1).
        elasticsearchClient.index(r -> r
                .index("products_v1")
                .id(probeId.toString())
                .version(1L)
                .versionType(VersionType.External)
                .refresh(Refresh.True)
                .document(probeDoc));

        GetResponse<ProductDocument> stored = elasticsearchClient.get(
                r -> r.index("products").id(probeId.toString()), ProductDocument.class
        );
        assertThat(stored.found()).isTrue();
        assertThat(stored.version()).isEqualTo(1L);
        assertThat(stored.source().version()).isEqualTo(0L);

        // Strict external versioning rejects duplicate version 1 with HTTP 409 Conflict
        assertThatThrownBy(() -> elasticsearchClient.index(r -> r
                .index("products_v1")
                .id(probeId.toString())
                .version(1L)
                .versionType(VersionType.External)
                .document(probeDoc)))
                .satisfies(ex -> {
                    int status;
                    if (ex instanceof ElasticsearchException esEx) {
                        status = esEx.status();
                    } else if (ex instanceof ResponseException respEx) {
                        status = respEx.getResponse().getStatusLine().getStatusCode();
                    } else {
                        throw new AssertionError("Unexpected exception type: " + ex.getClass(), ex);
                    }
                    assertThat(status).isEqualTo(409);
                });

        // Clean up probe doc so it does not affect seed count assertions
        elasticsearchClient.delete(r -> r.index("products_v1").id(probeId.toString()).refresh(Refresh.True));
    }

    @Test
    void handlesCreationUpdateDuplicateOutOfOrderAndDeactivationWithoutResurrection() throws Exception {
        UUID productId = UUID.randomUUID();
        UUID categoryId = UUID.randomUUID();
        Instant t0 = Instant.now();

        // 1. Creation (aggregateVersion = 0 -> esVersion = 1)
        publishEvent(CatalogEventContract.EVENT_PRODUCT_CREATED, productId, "KBD-100",
                "Mechanical Keyboard", "Tactile brown switches", 12999L, "USD", categoryId, "ACTIVE", 0L, t0);
        awaitDocumentVersion(productId, 1L);

        GetResponse<ProductDocument> created = getDoc(productId);
        assertThat(created.found()).isTrue();
        assertThat(created.version()).isEqualTo(1L);
        assertThat(created.source().name()).isEqualTo("Mechanical Keyboard");
        assertThat(created.source().priceCents()).isEqualTo(12999L);
        assertThat(created.source().status()).isEqualTo("ACTIVE");

        // 2. Update (aggregateVersion = 1 -> esVersion = 2)
        publishEvent(CatalogEventContract.EVENT_PRODUCT_UPDATED, productId, "KBD-100",
                "Mechanical Keyboard Pro", "Hot-swappable switches", 14999L, "USD", categoryId, "ACTIVE", 1L, t0.plusSeconds(1));
        awaitDocumentVersion(productId, 2L);

        GetResponse<ProductDocument> updated = getDoc(productId);
        assertThat(updated.source().name()).isEqualTo("Mechanical Keyboard Pro");
        assertThat(updated.source().priceCents()).isEqualTo(14999L);

        // 3. Duplicate event (aggregateVersion = 1 again -> 409 conflict handled cleanly)
        double conflictsBefore = counterValue(CatalogEventContract.EVENT_PRODUCT_UPDATED, "conflict");
        publishEvent(CatalogEventContract.EVENT_PRODUCT_UPDATED, productId, "KBD-100",
                "Mechanical Keyboard Pro", "Hot-swappable switches", 14999L, "USD", categoryId, "ACTIVE", 1L, t0.plusSeconds(2));
        awaitCondition(() -> counterValue(CatalogEventContract.EVENT_PRODUCT_UPDATED, "conflict") >= conflictsBefore + 1.0,
                Duration.ofSeconds(10));
        assertThat(getDoc(productId).version()).isEqualTo(2L);

        // 4. Out-of-order: jump to v3, then deliver stale v2 -> v3 remains intact
        publishEvent(CatalogEventContract.EVENT_PRODUCT_UPDATED, productId, "KBD-100",
                "Mechanical Keyboard Ultra", "Wireless RGB", 17999L, "USD", categoryId, "ACTIVE", 3L, t0.plusSeconds(3));
        awaitDocumentVersion(productId, 4L);

        double conflictsBeforeStale = counterValue(CatalogEventContract.EVENT_PRODUCT_UPDATED, "conflict");
        publishEvent(CatalogEventContract.EVENT_PRODUCT_UPDATED, productId, "KBD-100",
                "Stale V2 Name", "Should be ignored", 9999L, "USD", categoryId, "ACTIVE", 2L, t0.plusSeconds(4));
        awaitCondition(() -> counterValue(CatalogEventContract.EVENT_PRODUCT_UPDATED, "conflict") >= conflictsBeforeStale + 1.0,
                Duration.ofSeconds(10));

        GetResponse<ProductDocument> afterStale = getDoc(productId);
        assertThat(afterStale.version()).isEqualTo(4L);
        assertThat(afterStale.source().name()).isEqualTo("Mechanical Keyboard Ultra");

        // 5. Deactivation (aggregateVersion = 4 -> esVersion = 5, status = INACTIVE)
        publishEvent(CatalogEventContract.EVENT_PRODUCT_DEACTIVATED, productId, "KBD-100",
                "Mechanical Keyboard Ultra", "Wireless RGB", 17999L, "USD", categoryId, "INACTIVE", 4L, t0.plusSeconds(5));
        awaitDocumentVersion(productId, 5L);

        GetResponse<ProductDocument> deactivated = getDoc(productId);
        assertThat(deactivated.found()).isTrue();
        assertThat(deactivated.source().status()).isEqualTo("INACTIVE");
        assertThat(deactivated.version()).isEqualTo(5L);

        // 6. Stale ProductCreated (v0) cannot resurrect deactivated product
        double createdConflictsBefore = counterValue(CatalogEventContract.EVENT_PRODUCT_CREATED, "conflict");
        publishEvent(CatalogEventContract.EVENT_PRODUCT_CREATED, productId, "KBD-100",
                "Mechanical Keyboard", "Tactile brown switches", 12999L, "USD", categoryId, "ACTIVE", 0L, t0);
        awaitCondition(() -> counterValue(CatalogEventContract.EVENT_PRODUCT_CREATED, "conflict") >= createdConflictsBefore + 1.0,
                Duration.ofSeconds(10));

        elasticsearchClient.indices().refresh(r -> r.index("products"));
        GetResponse<ProductDocument> stillInactive = getDoc(productId);
        assertThat(stillInactive.source().status()).isEqualTo("INACTIVE");
        assertThat(stillInactive.version()).isEqualTo(5L);

        // Active-only filter query excludes the deactivated product
        SearchResponse<ProductDocument> activeSearch = elasticsearchClient.search(s -> s
                        .index("products")
                        .query(q -> q.bool(b -> b
                                .filter(f -> f.term(t -> t.field("id").value(productId.toString())))
                                .filter(f -> f.term(t -> t.field("status").value("ACTIVE"))))),
                ProductDocument.class);
        assertThat(activeSearch.hits().total().value()).isZero();
    }

    @Test
    void verifiesSeededDatasetParityIncludingInactiveProducts() throws Exception {
        UUID seedCategoryId = UUID.randomUUID();
        int totalSeeded = 25;
        int deactivatedCount = 5;
        Instant baseTime = Instant.now();

        List<UUID> seededIds = new ArrayList<>(totalSeeded);
        for (int i = 0; i < totalSeeded; i++) {
            UUID id = UUID.randomUUID();
            seededIds.add(id);
            publishEvent(CatalogEventContract.EVENT_PRODUCT_CREATED, id, "SEED-IT-" + i,
                    "Seeded Product " + i, "Seeded catalog item " + i, 1000L + i * 100L,
                    "USD", seedCategoryId, "ACTIVE", 0L, baseTime);
        }
        for (int i = 0; i < deactivatedCount; i++) {
            UUID id = seededIds.get(i);
            publishEvent(CatalogEventContract.EVENT_PRODUCT_DEACTIVATED, id, "SEED-IT-" + i,
                    "Seeded Product " + i, "Seeded catalog item " + i, 1000L + i * 100L,
                    "USD", seedCategoryId, "INACTIVE", 1L, baseTime.plusSeconds(1));
        }

        // Wait for consumer catch-up and refresh index
        awaitCondition(() -> {
            try {
                elasticsearchClient.indices().refresh(r -> r.index("products"));
                long totalInCategory = countByCategoryAndStatus(seedCategoryId, null);
                long inactiveInCategory = countByCategoryAndStatus(seedCategoryId, "INACTIVE");
                return totalInCategory == totalSeeded && inactiveInCategory == deactivatedCount;
            } catch (Exception ex) {
                return false;
            }
        }, Duration.ofSeconds(20));

        assertThat(countByCategoryAndStatus(seedCategoryId, null)).isEqualTo(totalSeeded);
        assertThat(countByCategoryAndStatus(seedCategoryId, "ACTIVE")).isEqualTo(totalSeeded - deactivatedCount);
        assertThat(countByCategoryAndStatus(seedCategoryId, "INACTIVE")).isEqualTo(deactivatedCount);
    }

    @Test
    void routesPoisonMessagesToDltWithoutBlockingSubsequentValidEvents() throws Exception {
        String sharedKey = UUID.randomUUID().toString();
        double dltBefore = counterValue("UNKNOWN", "dlt");

        // 1. Malformed JSON poison pill
        kafkaTemplate.send(CatalogEventContract.TOPIC_PRODUCT_V1, sharedKey, "{malformed-json").get(5, TimeUnit.SECONDS);

        // 2. Negative aggregateVersion poison pill
        UUID badVersionProductId = UUID.randomUUID();
        publishEvent(CatalogEventContract.EVENT_PRODUCT_CREATED, badVersionProductId, "BAD-VER",
                "Bad Version", "Invalid version", 500L, "USD", UUID.randomUUID(), "ACTIVE", -1L, Instant.now());

        // 3. Subsequent valid event on the same key/partition
        UUID validProductId = UUID.randomUUID();
        publishEvent(CatalogEventContract.EVENT_PRODUCT_CREATED, validProductId, "GOOD-AFTER-DLT",
                "Recovered Partition Product", "Must not be blocked", 2500L, "USD", UUID.randomUUID(), "ACTIVE", 0L, Instant.now());

        // Verify valid product is indexed
        awaitDocumentVersion(validProductId, 1L);
        assertThat(getDoc(validProductId).source().sku()).isEqualTo("GOOD-AFTER-DLT");

        // Verify poison messages reached catalog.product.v1.dlt
        List<ConsumerRecord<String, String>> dltRecords = consumeDltRecords(2, Duration.ofSeconds(15));
        assertThat(dltRecords).hasSizeGreaterThanOrEqualTo(2);
        assertThat(dltRecords.stream().map(ConsumerRecord::value)).anyMatch(v -> v.contains("{malformed-json"));
        assertThat(dltRecords.stream().map(ConsumerRecord::value)).anyMatch(v -> v.contains("BAD-VER"));
        assertThat(dltRecords.getFirst().headers().lastHeader("dlt-original-topic")).isNotNull();
        assertThat(dltRecords.getFirst().headers().lastHeader("dlt-exception-class")).isNotNull();
        assertThat(counterValue("UNKNOWN", "dlt") + counterValue(CatalogEventContract.EVENT_PRODUCT_CREATED, "dlt"))
                .isGreaterThanOrEqualTo(dltBefore + 2.0);
    }

    @Test
    void exposesActuatorHealthAndPrometheusMetrics() throws Exception {
        ResponseEntity<String> healthResp = restTemplate.getForEntity("/actuator/health", String.class);
        assertThat(healthResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        JsonNode healthJson = objectMapper.readTree(healthResp.getBody());
        assertThat(healthJson.path("status").asText()).isEqualTo("UP");
        assertThat(healthJson.path("components").path("elasticsearch").path("status").asText()).isEqualTo("UP");

        ResponseEntity<String> promResp = restTemplate.getForEntity("/actuator/prometheus", String.class);
        assertThat(promResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(promResp.getBody()).contains("search_indexer_es_duration_seconds");
    }

    private void publishEvent(
            String eventType,
            UUID productId,
            String sku,
            String name,
            String description,
            long priceCents,
            String currency,
            UUID categoryId,
            String status,
            long aggregateVersion,
            Instant timestamp
    ) throws Exception {
        ProductSnapshot snapshot = new ProductSnapshot(
                productId, sku, name, description, priceCents, currency,
                categoryId, status, aggregateVersion, timestamp, timestamp
        );
        ProductEventPayload payload = new ProductEventPayload(
                CatalogEventContract.SCHEMA_VERSION_V1, productId, aggregateVersion, snapshot
        );
        EventEnvelope<ProductEventPayload> envelope = new EventEnvelope<>(
                UUID.randomUUID(), eventType, CatalogEventContract.SOURCE_CATALOG_SERVICE, timestamp, payload
        );
        String json = objectMapper.writeValueAsString(envelope);
        ProducerRecord<String, String> record = new ProducerRecord<>(
                CatalogEventContract.TOPIC_PRODUCT_V1, productId.toString(), json
        );
        record.headers().add(new RecordHeader("eventType", eventType.getBytes(StandardCharsets.UTF_8)));
        kafkaTemplate.send(record).get(5, TimeUnit.SECONDS);
    }

    private GetResponse<ProductDocument> getDoc(UUID productId) throws Exception {
        return elasticsearchClient.get(r -> r.index("products").id(productId.toString()), ProductDocument.class);
    }

    private long countByCategoryAndStatus(UUID categoryId, String status) throws Exception {
        SearchResponse<ProductDocument> response = elasticsearchClient.search(s -> s
                        .index("products")
                        .size(0)
                        .trackTotalHits(t -> t.enabled(true))
                        .query(q -> q.bool(b -> {
                            b.filter(f -> f.term(t -> t.field("categoryId").value(categoryId.toString())));
                            if (status != null) {
                                b.filter(f -> f.term(t -> t.field("status").value(status)));
                            }
                            return b;
                        })),
                ProductDocument.class);
        return response.hits().total().value();
    }

    private void awaitDocumentVersion(UUID productId, long expectedEsVersion) {
        awaitCondition(() -> {
            try {
                GetResponse<ProductDocument> resp = getDoc(productId);
                return resp.found() && resp.version() == expectedEsVersion;
            } catch (Exception ex) {
                return false;
            }
        }, Duration.ofSeconds(15));
    }

    private List<ConsumerRecord<String, String>> consumeDltRecords(int expectedCount, Duration timeout) {
        Map<String, Object> props = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, SearchTestContainers.KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "dlt-verifier-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class
        );
        List<ConsumerRecord<String, String>> collected = new ArrayList<>();
        long deadlineNanos = System.nanoTime() + timeout.toNanos();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(CatalogEventContract.TOPIC_PRODUCT_V1 + ".dlt"));
            while (collected.size() < expectedCount && System.nanoTime() < deadlineNanos) {
                ConsumerRecords<String, String> polled = consumer.poll(Duration.ofMillis(250));
                polled.forEach(collected::add);
            }
        }
        return collected;
    }

    private double counterValue(String eventType, String outcome) {
        var counter = meterRegistry.find(SearchIndexerMetrics.METRIC_EVENTS_PROCESSED)
                .tag("eventType", eventType)
                .tag("outcome", outcome)
                .counter();
        return counter != null ? counter.count() : 0.0;
    }

    private void awaitCondition(BooleanSupplier condition, Duration timeout) {
        long deadlineNanos = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadlineNanos) {
            if (condition.getAsBoolean()) {
                return;
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(100));
        }
        assertThat(condition.getAsBoolean()).as("Condition not met within " + timeout).isTrue();
    }
}
