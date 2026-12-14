package com.flashcart.search;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch.core.GetResponse;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.common.event.EventEnvelope;
import com.flashcart.common.event.catalog.CatalogEventContract;
import com.flashcart.common.event.catalog.ProductEventPayload;
import com.flashcart.common.event.catalog.ProductSnapshot;
import com.flashcart.search.consumer.ConsumerOutageRecoveryManager;
import com.flashcart.search.consumer.ProductEventKafkaListener;
import com.flashcart.search.consumer.TransientIndexingException;
import com.flashcart.search.index.ElasticsearchIndexBootstrapper;
import com.flashcart.search.index.ElasticsearchProductIndexWriter;
import com.flashcart.search.index.ProductDocument;
import com.flashcart.search.index.ProductIndexWriter;
import com.flashcart.search.index.WriteOutcome;
import com.flashcart.search.metrics.SearchIndexerMetrics;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.elasticsearch.ElasticsearchContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = "spring.main.allow-bean-definition-overriding=true"
)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class SearchOutageRecoveryIntegrationTest {

    private static final String TEST_GROUP_ID = "search-outage-it-" + UUID.randomUUID();
    private static final String TEST_TOPIC = "catalog.product.v1.outage-it";
    private static final String TEST_DLT_TOPIC = "catalog.product.v1.outage-it.dlt";

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", SearchTestContainers.KAFKA::getBootstrapServers);
        registry.add("spring.kafka.listener.auto-startup", () -> "true");
        registry.add("spring.kafka.admin.auto-create", () -> "true");
        registry.add("spring.kafka.consumer.group-id", () -> TEST_GROUP_ID);
        registry.add("flashcart.search.elasticsearch.uris", () -> "http://" + SearchTestContainers.ELASTICSEARCH.getHttpHostAddress());
        registry.add("flashcart.search.bootstrap.enabled", () -> "true");
        registry.add("flashcart.search.kafka.topic", () -> TEST_TOPIC);
        registry.add("flashcart.search.kafka.dlt-topic", () -> TEST_DLT_TOPIC);
        // Disable automatic scheduled probe so the test controls outage window deterministically
        registry.add("flashcart.search.kafka.recovery.enabled", () -> "false");
        registry.add("flashcart.search.kafka.retry.max-retries", () -> "3");
        registry.add("flashcart.search.kafka.retry.initial-interval-ms", () -> "100");
        registry.add("flashcart.search.kafka.retry.multiplier", () -> "1.5");
        registry.add("flashcart.search.kafka.retry.max-interval-ms", () -> "300");
    }

    @TestConfiguration
    static class FaultInjectionConfig {

        @Bean
        @Primary
        FaultInjectingProductIndexWriter faultInjectingProductIndexWriter(
                ElasticsearchClient elasticsearchClient,
                ElasticsearchIndexBootstrapper bootstrapper,
                SearchIndexerMetrics metrics
        ) {
            ElasticsearchProductIndexWriter delegate =
                    new ElasticsearchProductIndexWriter(elasticsearchClient, bootstrapper, metrics);
            return new FaultInjectingProductIndexWriter(delegate);
        }
    }

    static class FaultInjectingProductIndexWriter implements ProductIndexWriter {

        private final ProductIndexWriter delegate;
        private final AtomicInteger remainingTransientFailures = new AtomicInteger(0);
        private final AtomicBoolean persistentOutage = new AtomicBoolean(false);
        private final AtomicInteger totalAttempts = new AtomicInteger(0);

        FaultInjectingProductIndexWriter(ProductIndexWriter delegate) {
            this.delegate = delegate;
        }

        void reset() {
            remainingTransientFailures.set(0);
            persistentOutage.set(false);
            totalAttempts.set(0);
        }

        void failNextAttempts(int count) {
            remainingTransientFailures.set(count);
        }

        void setPersistentOutage(boolean active) {
            persistentOutage.set(active);
        }

        int getTotalAttempts() {
            return totalAttempts.get();
        }

        @Override
        public WriteOutcome indexProduct(ProductDocument document, long externalVersion) {
            totalAttempts.incrementAndGet();
            if (persistentOutage.get()) {
                throw new TransientIndexingException("Simulated prolonged Elasticsearch outage");
            }
            if (remainingTransientFailures.getAndUpdate(v -> Math.max(0, v - 1)) > 0) {
                throw new TransientIndexingException("Simulated transient Elasticsearch 503");
            }
            return delegate.indexProduct(document, externalVersion);
        }
    }

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private ElasticsearchClient elasticsearchClient;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private FaultInjectingProductIndexWriter faultInjectingWriter;

    @Autowired
    private ConsumerOutageRecoveryManager outageRecoveryManager;

    @Autowired
    private ElasticsearchIndexBootstrapper bootstrapper;

    @BeforeEach
    void resetFaults() {
        faultInjectingWriter.reset();
    }

    @Test
    void recoversFromTransientFailureWithinThreeRetriesWithBackoff() throws Exception {
        UUID productId = UUID.randomUUID();
        faultInjectingWriter.failNextAttempts(2);

        publishCreatedEvent(productId, "TRANSIENT-OK");

        awaitCondition(() -> isIndexed(productId, 1L), Duration.ofSeconds(15));
        // 2 failures + 1 successful retry = 3 attempts
        assertThat(faultInjectingWriter.getTotalAttempts()).isEqualTo(3);
        assertThat(outageRecoveryManager.isPausedForOutage(ProductEventKafkaListener.LISTENER_ID)).isFalse();
        assertThat(countDltRecords(Duration.ofSeconds(1))).isZero();
    }

    @Test
    void prolongedOutageKeepsOffsetUncommittedPausesConsumerAndRetriesAfterResume() throws Exception {
        UUID productId = UUID.randomUUID();
        faultInjectingWriter.setPersistentOutage(true);

        SendResult<String, String> sendResult = publishCreatedEvent(productId, "OUTAGE-RECOVERY");
        TopicPartition partition = new TopicPartition(
                sendResult.getRecordMetadata().topic(),
                sendResult.getRecordMetadata().partition()
        );
        long failedOffset = sendResult.getRecordMetadata().offset();

        // Wait until 1 initial attempt + 3 retries = 4 attempts exhaust and listener pauses
        awaitCondition(
                () -> outageRecoveryManager.isPausedForOutage(ProductEventKafkaListener.LISTENER_ID),
                Duration.ofSeconds(15)
        );
        assertThat(faultInjectingWriter.getTotalAttempts()).isGreaterThanOrEqualTo(4);
        assertThat(isIndexed(productId, 1L)).isFalse();

        // Verify the failed offset is NOT committed during the outage
        Long committedDuringOutage = getCommittedOffset(partition);
        if (committedDuringOutage != null) {
            assertThat(committedDuringOutage).isLessThanOrEqualTo(failedOffset);
        }
        // Verify healthy record was NOT dumped into DLT
        assertThat(countDltRecords(Duration.ofSeconds(1))).isZero();

        // Simulate Elasticsearch coming back online (also reset bootstrapper to verify lazy re-bootstrap)
        faultInjectingWriter.setPersistentOutage(false);
        bootstrapper.resetReadiness();
        outageRecoveryManager.tryRecoverPausedListeners();

        // Listener resumes, retries the exact uncommitted record, indexes it, and commits offset
        awaitCondition(() -> isIndexed(productId, 1L), Duration.ofSeconds(15));
        assertThat(outageRecoveryManager.isPausedForOutage(ProductEventKafkaListener.LISTENER_ID)).isFalse();

        awaitCondition(() -> {
            Long committedAfterResume = getCommittedOffset(partition);
            return committedAfterResume != null && committedAfterResume > failedOffset;
        }, Duration.ofSeconds(10));
    }

    private SendResult<String, String> publishCreatedEvent(UUID productId, String sku) throws Exception {
        Instant now = Instant.now();
        ProductSnapshot snapshot = new ProductSnapshot(
                productId, sku, "Resilient Product", "Outage recovery test",
                4999L, "USD", UUID.randomUUID(), "ACTIVE", 0L, now, now
        );
        ProductEventPayload payload = new ProductEventPayload(
                CatalogEventContract.SCHEMA_VERSION_V1, productId, 0L, snapshot
        );
        EventEnvelope<ProductEventPayload> envelope = new EventEnvelope<>(
                UUID.randomUUID(),
                CatalogEventContract.EVENT_PRODUCT_CREATED,
                CatalogEventContract.SOURCE_CATALOG_SERVICE,
                now,
                payload
        );
        String json = objectMapper.writeValueAsString(envelope);
        ProducerRecord<String, String> record = new ProducerRecord<>(
                TEST_TOPIC, productId.toString(), json
        );
        return kafkaTemplate.send(record).get(5, TimeUnit.SECONDS);
    }

    private boolean isIndexed(UUID productId, long expectedVersion) {
        try {
            GetResponse<ProductDocument> response = elasticsearchClient.get(
                    r -> r.index("products").id(productId.toString()),
                    ProductDocument.class
            );
            return response.found() && response.version() == expectedVersion;
        } catch (Exception ex) {
            return false;
        }
    }

    private Long getCommittedOffset(TopicPartition partition) {
        try (AdminClient admin = AdminClient.create(
                Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, SearchTestContainers.KAFKA.getBootstrapServers()))) {
            Map<TopicPartition, OffsetAndMetadata> offsets =
                    admin.listConsumerGroupOffsets(TEST_GROUP_ID).partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS);
            OffsetAndMetadata meta = offsets.get(partition);
            return meta != null ? meta.offset() : null;
        } catch (Exception ex) {
            return null;
        }
    }

    private int countDltRecords(Duration pollWindow) {
        Map<String, Object> props = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, SearchTestContainers.KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "outage-dlt-check-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class
        );
        int count = 0;
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(TEST_DLT_TOPIC));
            ConsumerRecords<String, String> records = consumer.poll(pollWindow);
            count += records.count();
        }
        return count;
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
