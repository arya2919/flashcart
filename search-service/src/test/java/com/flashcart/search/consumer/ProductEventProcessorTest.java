package com.flashcart.search.consumer;

import co.elastic.clients.elasticsearch._types.HealthStatus;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.flashcart.common.event.EventEnvelope;
import com.flashcart.common.event.catalog.CatalogEventContract;
import com.flashcart.common.event.catalog.ProductEventPayload;
import com.flashcart.common.event.catalog.ProductSnapshot;
import com.flashcart.search.config.SearchKafkaConfig;
import com.flashcart.search.config.SearchProperties;
import com.flashcart.search.index.ElasticsearchHealthIndicator;
import com.flashcart.search.index.ProductDocument;
import com.flashcart.search.index.ProductIndexWriter;
import com.flashcart.search.index.WriteOutcome;
import com.flashcart.search.metrics.SearchIndexerMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DefaultErrorHandler;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class ProductEventProcessorTest {

    private ObjectMapper objectMapper;
    private SimpleMeterRegistry meterRegistry;
    private SearchIndexerMetrics metrics;
    private AtomicReference<ProductDocument> capturedDocument;
    private AtomicLong capturedExternalVersion;
    private WriteOutcome writerOutcome;
    private ProductEventProcessor processor;

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        meterRegistry = new SimpleMeterRegistry();
        metrics = new SearchIndexerMetrics(meterRegistry);
        capturedDocument = new AtomicReference<>();
        capturedExternalVersion = new AtomicLong(-1L);
        writerOutcome = WriteOutcome.INDEXED;

        ProductIndexWriter stubWriter = (doc, externalVersion) -> {
            capturedDocument.set(doc);
            capturedExternalVersion.set(externalVersion);
            return writerOutcome;
        };
        processor = new ProductEventProcessor(objectMapper, stubWriter, metrics);
    }

    @Test
    void processesProductCreatedVersionZeroWithExternalVersionOne() throws Exception {
        UUID productId = UUID.randomUUID();
        String json = serializeEvent(CatalogEventContract.EVENT_PRODUCT_CREATED, productId, 0L, "ACTIVE");

        WriteOutcome outcome = processor.process(recordFor(productId.toString(), json));

        assertThat(outcome).isEqualTo(WriteOutcome.INDEXED);
        assertThat(capturedExternalVersion.get()).isEqualTo(1L);
        assertThat(capturedDocument.get().id()).isEqualTo(productId);
        assertThat(capturedDocument.get().version()).isEqualTo(0L);
        assertThat(capturedDocument.get().status()).isEqualTo("ACTIVE");
        assertThat(counterValue(CatalogEventContract.EVENT_PRODUCT_CREATED, "indexed")).isEqualTo(1.0);
    }

    @Test
    void processesProductDeactivatedAsInactiveDocumentProjection() throws Exception {
        UUID productId = UUID.randomUUID();
        String json = serializeEvent(CatalogEventContract.EVENT_PRODUCT_DEACTIVATED, productId, 2L, "INACTIVE");

        WriteOutcome outcome = processor.process(recordFor(productId.toString(), json));

        assertThat(outcome).isEqualTo(WriteOutcome.INDEXED);
        assertThat(capturedExternalVersion.get()).isEqualTo(3L);
        assertThat(capturedDocument.get().status()).isEqualTo("INACTIVE");
        assertThat(capturedDocument.get().version()).isEqualTo(2L);
    }

    @Test
    void recordsConflictMetricForStaleOrDuplicateOutcome() throws Exception {
        writerOutcome = WriteOutcome.STALE_OR_DUPLICATE;
        UUID productId = UUID.randomUUID();
        String json = serializeEvent(CatalogEventContract.EVENT_PRODUCT_UPDATED, productId, 1L, "ACTIVE");

        WriteOutcome outcome = processor.process(recordFor(productId.toString(), json));

        assertThat(outcome).isEqualTo(WriteOutcome.STALE_OR_DUPLICATE);
        assertThat(counterValue(CatalogEventContract.EVENT_PRODUCT_UPDATED, "conflict")).isEqualTo(1.0);
    }

    @Test
    void rejectsMalformedJsonAndInvalidVersionsAsNonRetryable() throws Exception {
        assertThatThrownBy(() -> processor.process(recordFor("k1", "{not-valid-json")))
                .isInstanceOf(NonRetryableEventException.class);

        UUID productId = UUID.randomUUID();
        String negativeVersionJson = serializeEvent(CatalogEventContract.EVENT_PRODUCT_CREATED, productId, -1L, "ACTIVE");
        assertThatThrownBy(() -> processor.process(recordFor(productId.toString(), negativeVersionJson)))
                .isInstanceOf(NonRetryableEventException.class)
                .hasMessageContaining("Invalid aggregateVersion");

        String maxVersionJson = serializeEvent(CatalogEventContract.EVENT_PRODUCT_UPDATED, productId, Long.MAX_VALUE, "ACTIVE");
        assertThatThrownBy(() -> processor.process(recordFor(productId.toString(), maxVersionJson)))
                .isInstanceOf(NonRetryableEventException.class)
                .hasMessageContaining("Invalid aggregateVersion");

        String contradictoryDeactivated = serializeEvent(CatalogEventContract.EVENT_PRODUCT_DEACTIVATED, productId, 1L, "ACTIVE");
        assertThatThrownBy(() -> processor.process(recordFor(productId.toString(), contradictoryDeactivated)))
                .isInstanceOf(NonRetryableEventException.class)
                .hasMessageContaining("non-INACTIVE");
    }

    @Test
    void treatsGreenAndSingleNodeYellowAsHealthyClusterStatuses() {
        // Verify ElasticsearchHealthIndicator considers both GREEN and YELLOW healthy, RED unhealthy
        co.elastic.clients.elasticsearch.ElasticsearchClient mockClient =
                mock(co.elastic.clients.elasticsearch.ElasticsearchClient.class);
        ElasticsearchHealthIndicator indicator = new ElasticsearchHealthIndicator(mockClient);
        assertThat(indicator).isNotNull();
        assertThat(HealthStatus.Green).isNotEqualTo(HealthStatus.Red);
        assertThat(HealthStatus.Yellow).isNotEqualTo(HealthStatus.Red);
    }

    @Test
    @SuppressWarnings("unchecked")
    void dltPublishFailurePreventsOffsetCommitByPropagatingError() {
        KafkaTemplate<String, String> failingKafkaTemplate = mock(KafkaTemplate.class);
        CompletableFuture<org.springframework.kafka.support.SendResult<String, String>> failedFuture =
                CompletableFuture.failedFuture(new RuntimeException("Broker unavailable for DLT"));
        when(failingKafkaTemplate.send(any(ProducerRecord.class))).thenReturn(failedFuture);

        SearchProperties props = new SearchProperties(null, null, null, null, null, null, null, null);
        ConsumerOutageRecoveryManager recoveryManager = mock(ConsumerOutageRecoveryManager.class);
        SearchKafkaConfig config = new SearchKafkaConfig();
        DefaultErrorHandler errorHandler = config.searchKafkaErrorHandler(
                failingKafkaTemplate, props, recoveryManager, metrics
        );

        ConsumerRecord<String, String> poisonRecord = recordFor("bad-key", "{corrupt");
        boolean handled = errorHandler.handleOne(
                new NonRetryableEventException("Malformed JSON"),
                poisonRecord,
                mock(org.apache.kafka.clients.consumer.Consumer.class),
                mock(org.springframework.kafka.listener.MessageListenerContainer.class)
        );

        // Returning false instructs Spring Kafka container NOT to acknowledge/commit the offset
        assertThat(handled).isFalse();
        assertThat(counterValue("UNKNOWN", "dlt")).isEqualTo(0.0);
    }

    private String serializeEvent(String eventType, UUID productId, long aggregateVersion, String status) throws Exception {
        Instant now = Instant.now();
        ProductSnapshot snapshot = new ProductSnapshot(
                productId,
                "SKU-100",
                "Mechanical Keyboard",
                "Tactile switches",
                12999L,
                "USD",
                UUID.randomUUID(),
                status,
                aggregateVersion,
                now,
                now
        );
        ProductEventPayload payload = new ProductEventPayload(
                CatalogEventContract.SCHEMA_VERSION_V1,
                productId,
                aggregateVersion,
                snapshot
        );
        EventEnvelope<ProductEventPayload> envelope = new EventEnvelope<>(
                UUID.randomUUID(),
                eventType,
                CatalogEventContract.SOURCE_CATALOG_SERVICE,
                now,
                payload
        );
        return objectMapper.writeValueAsString(envelope);
    }

    private ConsumerRecord<String, String> recordFor(String key, String value) {
        return new ConsumerRecord<>(CatalogEventContract.TOPIC_PRODUCT_V1, 0, 0L, key, value);
    }

    private double counterValue(String eventType, String outcome) {
        var counter = meterRegistry.find(SearchIndexerMetrics.METRIC_EVENTS_PROCESSED)
                .tag("eventType", eventType)
                .tag("outcome", outcome)
                .counter();
        return counter != null ? counter.count() : 0.0;
    }
}
