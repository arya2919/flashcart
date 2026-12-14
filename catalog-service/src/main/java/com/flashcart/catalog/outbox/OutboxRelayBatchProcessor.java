package com.flashcart.catalog.outbox;

import com.flashcart.catalog.domain.OutboxEventEntity;
import com.flashcart.catalog.repository.OutboxEventRepository;
import com.flashcart.common.event.catalog.CatalogEventContract;
import com.flashcart.outbox.OutboxHeaderCustomizer;
import com.flashcart.outbox.OutboxRecord;
import com.flashcart.outbox.OutboxRelayProcessor;
import com.flashcart.outbox.OutboxRelayProperties;
import com.flashcart.outbox.OutboxStore;
import com.flashcart.outbox.OutboxTopicResolver;
import com.flashcart.outbox.OutboxTraceContext;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

@Component
public class OutboxRelayBatchProcessor {

    private final OutboxEventRepository outboxEventRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final OutboxProperties properties;
    private final OutboxMetrics outboxMetrics;
    private final OutboxTraceContext traceContext;

    @Autowired
    public OutboxRelayBatchProcessor(
            OutboxEventRepository outboxEventRepository,
            KafkaTemplate<String, String> kafkaTemplate,
            OutboxProperties properties,
            OutboxMetrics outboxMetrics,
            ObjectProvider<OutboxTraceContext> traceContextProvider
    ) {
        this(
                outboxEventRepository,
                kafkaTemplate,
                properties,
                outboxMetrics,
                traceContextProvider != null ? traceContextProvider.getIfAvailable(OutboxTraceContext::noop) : OutboxTraceContext.noop()
        );
    }

    public OutboxRelayBatchProcessor(
            OutboxEventRepository outboxEventRepository,
            KafkaTemplate<String, String> kafkaTemplate,
            OutboxProperties properties,
            OutboxMetrics outboxMetrics
    ) {
        this(outboxEventRepository, kafkaTemplate, properties, outboxMetrics, OutboxTraceContext.noop());
    }

    private OutboxRelayBatchProcessor(
            OutboxEventRepository outboxEventRepository,
            KafkaTemplate<String, String> kafkaTemplate,
            OutboxProperties properties,
            OutboxMetrics outboxMetrics,
            OutboxTraceContext traceContext
    ) {
        this.outboxEventRepository = outboxEventRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.properties = properties;
        this.outboxMetrics = outboxMetrics;
        this.traceContext = traceContext != null ? traceContext : OutboxTraceContext.noop();
    }

    @Transactional(timeoutString = "${flashcart.outbox.relay.transaction-timeout-seconds:30}")
    public int publishNextBatch() {
        Map<UUID, OutboxEventEntity> claimedEntities = new HashMap<>();
        OutboxStore jpaAdapter = new OutboxStore() {
            @Override
            public List<OutboxRecord> claimUnpublishedBatch(int batchSize) {
                List<OutboxEventEntity> entities = outboxEventRepository.claimUnpublishedBatch(batchSize);
                claimedEntities.clear();
                return entities.stream()
                        .peek(e -> claimedEntities.put(e.getId(), e))
                        .map(e -> new OutboxRecord(
                                e.getId(),
                                e.getAggregateType(),
                                e.getAggregateId(),
                                e.getEventType(),
                                e.getPayload(),
                                e.getCreatedAt(),
                                e.getTraceparent(),
                                e.getTracestate()
                        ))
                        .toList();
            }

            @Override
            public void markPublished(UUID eventId, Instant publishedAt) {
                OutboxEventEntity entity = claimedEntities.get(eventId);
                if (entity != null) {
                    entity.markPublished(publishedAt);
                }
            }

            @Override
            public long countPending() {
                return outboxEventRepository.countByPublishedAtIsNull();
            }

            @Override
            public Optional<Instant> findOldestPendingCreatedAt() {
                return outboxEventRepository.findOldestUnpublishedCreatedAt();
            }
        };

        OutboxRelayProperties starterProps = new OutboxRelayProperties(
                new OutboxRelayProperties.Relay(
                        properties.relay().enabled(),
                        properties.relay().pollIntervalMs(),
                        properties.relay().pollIntervalMs(),
                        properties.relay().batchSize(),
                        properties.relay().sendTimeoutMs(),
                        properties.relay().transactionTimeoutSeconds()
                ),
                new OutboxRelayProperties.Topic(
                        properties.topic().name(),
                        properties.topic().partitions(),
                        properties.topic().replicas(),
                        properties.topic().autoCreate()
                ),
                Map.of(),
                CatalogEventContract.SOURCE_CATALOG_SERVICE,
                CatalogEventContract.SCHEMA_VERSION_V1,
                new OutboxRelayProperties.Metrics("catalog.outbox")
        );

        OutboxRelayProcessor delegate = new OutboxRelayProcessor(
                jpaAdapter,
                kafkaTemplate,
                null,
                starterProps,
                OutboxTopicResolver.fromProperties(starterProps),
                OutboxHeaderCustomizer.standard(
                        CatalogEventContract.SOURCE_CATALOG_SERVICE,
                        CatalogEventContract.SCHEMA_VERSION_V1
                ),
                outboxMetrics::recordEventPublished,
                outboxMetrics::recordPublishFailure,
                traceContext
        );
        return delegate.publishBatchInCurrentTransaction();
    }
}
