package com.flashcart.catalog.outbox;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.catalog.domain.OutboxEventEntity;
import com.flashcart.catalog.domain.ProductEntity;
import com.flashcart.catalog.repository.OutboxEventRepository;
import com.flashcart.common.event.EventEnvelope;
import com.flashcart.common.event.catalog.CatalogEventContract;
import com.flashcart.common.event.catalog.ProductEventPayload;
import com.flashcart.common.event.catalog.ProductSnapshot;
import com.flashcart.outbox.OutboxTraceContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.UUID;

@Service
public class OutboxService {

    private static final Logger log = LoggerFactory.getLogger(OutboxService.class);

    private final OutboxEventRepository outboxEventRepository;
    private final ObjectMapper objectMapper;
    private final OutboxMetrics outboxMetrics;
    private final OutboxTraceContext traceContext;

    @Autowired
    public OutboxService(
            OutboxEventRepository outboxEventRepository,
            ObjectMapper objectMapper,
            OutboxMetrics outboxMetrics,
            ObjectProvider<OutboxTraceContext> traceContextProvider
    ) {
        this(
                outboxEventRepository,
                objectMapper,
                outboxMetrics,
                traceContextProvider != null ? traceContextProvider.getIfAvailable(OutboxTraceContext::noop) : OutboxTraceContext.noop()
        );
    }

    public OutboxService(
            OutboxEventRepository outboxEventRepository,
            ObjectMapper objectMapper,
            OutboxMetrics outboxMetrics
    ) {
        this(outboxEventRepository, objectMapper, outboxMetrics, OutboxTraceContext.noop());
    }

    private OutboxService(
            OutboxEventRepository outboxEventRepository,
            ObjectMapper objectMapper,
            OutboxMetrics outboxMetrics,
            OutboxTraceContext traceContext
    ) {
        this.outboxEventRepository = outboxEventRepository;
        this.objectMapper = objectMapper;
        this.outboxMetrics = outboxMetrics;
        this.traceContext = traceContext != null ? traceContext : OutboxTraceContext.noop();
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public OutboxEventEntity recordProductEvent(String eventType, ProductEntity product) {
        UUID eventId = UUID.randomUUID();
        Instant occurredAt = Instant.now();
        long version = product.getVersion() != null ? product.getVersion() : 0L;

        ProductSnapshot snapshot = new ProductSnapshot(
                product.getId(),
                product.getSku(),
                product.getName(),
                product.getDescription(),
                product.getPriceCents(),
                product.getCurrency(),
                product.getCategoryId(),
                product.getStatus().name(),
                version,
                product.getCreatedAt(),
                product.getUpdatedAt()
        );
        ProductEventPayload payload = new ProductEventPayload(
                CatalogEventContract.SCHEMA_VERSION_V1,
                product.getId(),
                version,
                snapshot
        );
        EventEnvelope<ProductEventPayload> envelope = new EventEnvelope<>(
                eventId,
                eventType,
                CatalogEventContract.SOURCE_CATALOG_SERVICE,
                occurredAt,
                payload
        );

        String serializedPayload = serialize(envelope, eventType, product.getId());
        OutboxTraceContext.TraceHeaders traceHeaders = traceContext.captureCurrent();
        OutboxEventEntity entity = new OutboxEventEntity(
                eventId,
                CatalogEventContract.AGGREGATE_TYPE_PRODUCT,
                product.getId(),
                eventType,
                serializedPayload,
                occurredAt,
                traceHeaders.traceparent(),
                traceHeaders.tracestate()
        );
        OutboxEventEntity saved = outboxEventRepository.saveAndFlush(entity);
        outboxMetrics.recordEventRecorded(eventType);
        log.debug(
                "Recorded outbox event eventId={} eventType={} aggregateId={} aggregateVersion={}",
                eventId, eventType, product.getId(), version
        );
        return saved;
    }

    private String serialize(EventEnvelope<ProductEventPayload> envelope, String eventType, UUID productId) {
        try {
            return objectMapper.writeValueAsString(envelope);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException(
                    "Failed to serialize outbox event " + eventType + " for product " + productId,
                    ex
            );
        }
    }
}
