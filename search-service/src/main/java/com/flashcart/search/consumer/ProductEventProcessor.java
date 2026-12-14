package com.flashcart.search.consumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.common.event.EventEnvelope;
import com.flashcart.common.event.catalog.CatalogEventContract;
import com.flashcart.common.event.catalog.ProductEventPayload;
import com.flashcart.common.event.catalog.ProductSnapshot;
import com.flashcart.search.index.ProductDocument;
import com.flashcart.search.index.ProductIndexWriter;
import com.flashcart.search.index.WriteOutcome;
import com.flashcart.search.metrics.SearchIndexerMetrics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.Set;

@Service
public class ProductEventProcessor {

    private static final Logger log = LoggerFactory.getLogger(ProductEventProcessor.class);
    private static final String STATUS_INACTIVE = "INACTIVE";
    private static final Set<String> SUPPORTED_EVENT_TYPES = Set.of(
            CatalogEventContract.EVENT_PRODUCT_CREATED,
            CatalogEventContract.EVENT_PRODUCT_UPDATED,
            CatalogEventContract.EVENT_PRODUCT_DEACTIVATED
    );
    private static final TypeReference<EventEnvelope<ProductEventPayload>> ENVELOPE_TYPE = new TypeReference<>() {
    };

    private final ObjectMapper objectMapper;
    private final ProductIndexWriter indexWriter;
    private final SearchIndexerMetrics metrics;

    public ProductEventProcessor(
            ObjectMapper objectMapper,
            ProductIndexWriter indexWriter,
            SearchIndexerMetrics metrics
    ) {
        this.objectMapper = objectMapper;
        this.indexWriter = indexWriter;
        this.metrics = metrics;
    }

    public WriteOutcome process(ConsumerRecord<String, String> record) {
        String rawPayload = record.value();
        if (rawPayload == null || rawPayload.isBlank()) {
            throw new NonRetryableEventException("Kafka record payload is null or blank at offset=" + record.offset());
        }

        EventEnvelope<ProductEventPayload> envelope = deserialize(rawPayload, record);
        validateEnvelopeAndPayload(envelope);

        ProductEventPayload payload = envelope.payload();
        ProductSnapshot snapshot = payload.product();
        long aggregateVersion = payload.aggregateVersion();
        long externalVersion = aggregateVersion + 1L;

        String effectiveStatus = CatalogEventContract.EVENT_PRODUCT_DEACTIVATED.equals(envelope.eventType())
                ? STATUS_INACTIVE
                : snapshot.status();

        ProductDocument document = ProductDocument.fromSnapshot(snapshot, aggregateVersion, effectiveStatus);
        WriteOutcome outcome = indexWriter.indexProduct(document, externalVersion);

        String metricOutcome = outcome == WriteOutcome.INDEXED ? "indexed" : "conflict";
        metrics.recordEventProcessed(envelope.eventType(), metricOutcome);
        metrics.recordEventLag(envelope.occurredAt());

        log.debug(
                "Processed catalog event eventId={} eventType={} productId={} aggregateVersion={} esVersion={} outcome={}",
                envelope.eventId(), envelope.eventType(), snapshot.id(), aggregateVersion, externalVersion, outcome
        );
        return outcome;
    }

    private EventEnvelope<ProductEventPayload> deserialize(String rawPayload, ConsumerRecord<String, String> record) {
        try {
            return objectMapper.readValue(rawPayload, ENVELOPE_TYPE);
        } catch (JsonProcessingException ex) {
            throw new NonRetryableEventException(
                    "Malformed JSON payload at topic=" + record.topic()
                            + " partition=" + record.partition()
                            + " offset=" + record.offset(),
                    ex
            );
        }
    }

    private void validateEnvelopeAndPayload(EventEnvelope<ProductEventPayload> envelope) {
        if (envelope == null) {
            throw new NonRetryableEventException("EventEnvelope is null");
        }
        if (envelope.eventId() == null) {
            throw new NonRetryableEventException("EventEnvelope.eventId is required");
        }
        if (envelope.eventType() == null || !SUPPORTED_EVENT_TYPES.contains(envelope.eventType())) {
            throw new NonRetryableEventException("Unsupported eventType: " + envelope.eventType());
        }

        ProductEventPayload payload = envelope.payload();
        if (payload == null) {
            throw new NonRetryableEventException("EventEnvelope.payload is required");
        }
        if (payload.schemaVersion() != CatalogEventContract.SCHEMA_VERSION_V1) {
            throw new NonRetryableEventException("Unsupported schemaVersion: " + payload.schemaVersion());
        }
        if (payload.aggregateId() == null) {
            throw new NonRetryableEventException("ProductEventPayload.aggregateId is required");
        }
        if (payload.aggregateVersion() < 0L || payload.aggregateVersion() == Long.MAX_VALUE) {
            throw new NonRetryableEventException(
                    "Invalid aggregateVersion=" + payload.aggregateVersion()
                            + " (must be >= 0 and < Long.MAX_VALUE)"
            );
        }

        ProductSnapshot product = payload.product();
        if (product == null) {
            throw new NonRetryableEventException("ProductEventPayload.product snapshot is required");
        }
        if (product.id() == null || !payload.aggregateId().equals(product.id())) {
            throw new NonRetryableEventException(
                    "Mismatched aggregateId=" + payload.aggregateId() + " and product.id=" + product.id()
            );
        }
        if (isBlank(product.sku()) || isBlank(product.name()) || product.description() == null
                || isBlank(product.currency()) || product.categoryId() == null
                || isBlank(product.status()) || product.createdAt() == null || product.updatedAt() == null) {
            throw new NonRetryableEventException(
                    "ProductSnapshot is missing required fields for productId=" + product.id()
            );
        }
        if (CatalogEventContract.EVENT_PRODUCT_DEACTIVATED.equals(envelope.eventType())
                && !STATUS_INACTIVE.equalsIgnoreCase(product.status())) {
            throw new NonRetryableEventException(
                    "ProductDeactivated event has non-INACTIVE status=" + product.status()
                            + " for productId=" + product.id()
            );
        }
    }

    private boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
