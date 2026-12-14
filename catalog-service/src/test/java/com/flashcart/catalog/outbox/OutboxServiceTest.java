package com.flashcart.catalog.outbox;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.flashcart.catalog.domain.OutboxEventEntity;
import com.flashcart.catalog.domain.ProductEntity;
import com.flashcart.catalog.domain.ProductStatus;
import com.flashcart.catalog.repository.OutboxEventRepository;
import com.flashcart.common.event.EventEnvelope;
import com.flashcart.common.event.catalog.CatalogEventContract;
import com.flashcart.common.event.catalog.ProductEventPayload;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OutboxServiceTest {

    @Mock
    private OutboxEventRepository outboxEventRepository;

    private ObjectMapper objectMapper;
    private OutboxMetrics outboxMetrics;
    private OutboxService outboxService;

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        outboxMetrics = new OutboxMetrics(new SimpleMeterRegistry(), outboxEventRepository);
        outboxService = new OutboxService(outboxEventRepository, objectMapper, outboxMetrics);
    }

    @Test
    void recordProductEventSerializesEnvelopeWithMatchingEventIdAndFullSnapshot() throws Exception {
        UUID productId = UUID.randomUUID();
        UUID categoryId = UUID.randomUUID();
        Instant now = Instant.parse("2026-12-10T16:45:00Z");
        ProductEntity product = new ProductEntity(
                productId, "KBD-100", "Mechanical Keyboard", "Tactile", 12999L, "USD", categoryId, ProductStatus.ACTIVE, now
        );
        ReflectionTestUtils.setField(product, "version", 3L);

        when(outboxEventRepository.saveAndFlush(any(OutboxEventEntity.class)))
                .thenAnswer(inv -> inv.getArgument(0));

        OutboxEventEntity saved = outboxService.recordProductEvent(CatalogEventContract.EVENT_PRODUCT_UPDATED, product);

        assertThat(saved.getId()).isNotNull();
        assertThat(saved.getAggregateType()).isEqualTo(CatalogEventContract.AGGREGATE_TYPE_PRODUCT);
        assertThat(saved.getAggregateId()).isEqualTo(productId);
        assertThat(saved.getEventType()).isEqualTo(CatalogEventContract.EVENT_PRODUCT_UPDATED);
        assertThat(saved.getPublishedAt()).isNull();

        EventEnvelope<ProductEventPayload> envelope = objectMapper.readValue(
                saved.getPayload(),
                new TypeReference<>() {}
        );
        assertThat(envelope.eventId()).isEqualTo(saved.getId());
        assertThat(envelope.eventType()).isEqualTo(CatalogEventContract.EVENT_PRODUCT_UPDATED);
        assertThat(envelope.source()).isEqualTo(CatalogEventContract.SOURCE_CATALOG_SERVICE);
        assertThat(envelope.occurredAt()).isEqualTo(saved.getCreatedAt());
        assertThat(envelope.payload().schemaVersion()).isEqualTo(CatalogEventContract.SCHEMA_VERSION_V1);
        assertThat(envelope.payload().aggregateId()).isEqualTo(productId);
        assertThat(envelope.payload().aggregateVersion()).isEqualTo(3L);
        assertThat(envelope.payload().product().sku()).isEqualTo("KBD-100");
        assertThat(envelope.payload().product().status()).isEqualTo("ACTIVE");
        assertThat(envelope.payload().product().version()).isEqualTo(3L);
    }

    @Test
    void recordProductEventThrowsUncheckedExceptionOnSerializationFailure() throws Exception {
        ObjectMapper brokenMapper = mock(ObjectMapper.class);
        when(brokenMapper.writeValueAsString(any()))
                .thenThrow(new JsonProcessingException("boom") {});
        OutboxService failingService = new OutboxService(outboxEventRepository, brokenMapper, outboxMetrics);

        ProductEntity product = new ProductEntity(
                UUID.randomUUID(), "KBD-ERR", "Err", "", 100L, "USD", UUID.randomUUID(), ProductStatus.ACTIVE, Instant.now()
        );
        ReflectionTestUtils.setField(product, "version", 0L);

        assertThatThrownBy(() -> failingService.recordProductEvent(CatalogEventContract.EVENT_PRODUCT_CREATED, product))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Failed to serialize outbox event");

        verify(outboxEventRepository, never()).saveAndFlush(any());
    }
}
