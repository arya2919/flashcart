package com.flashcart.outbox;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OutboxRelayProcessorTest {

    private OutboxStore outboxStore;
    private KafkaTemplate<String, String> kafkaTemplate;
    private SimpleMeterRegistry meterRegistry;
    private OutboxRelayMetrics metrics;
    private OutboxRelayProcessor processor;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        outboxStore = mock(OutboxStore.class);
        kafkaTemplate = mock(KafkaTemplate.class);
        meterRegistry = new SimpleMeterRegistry();
        OutboxRelayProperties properties = new OutboxRelayProperties(
                new OutboxRelayProperties.Relay(true, 1000L, 1000L, 10, 200L, 30),
                new OutboxRelayProperties.Topic("order.events.v1", 3, 1, true),
                Map.of(),
                "order-service",
                1,
                new OutboxRelayProperties.Metrics("order.outbox")
        );
        metrics = new OutboxRelayMetrics(meterRegistry, outboxStore, "order.outbox");
        processor = new OutboxRelayProcessor(
                outboxStore,
                kafkaTemplate,
                null,
                properties,
                OutboxTopicResolver.fromProperties(properties),
                OutboxHeaderCustomizer.standard("order-service", 1),
                metrics
        );
    }

    @Test
    @SuppressWarnings("unchecked")
    void publishesRecordWithStandardHeadersAndMarksPublished() {
        OutboxRecord event = new OutboxRecord(
                UUID.randomUUID(), "Order", UUID.randomUUID(), "OrderCreated", "{\"ok\":true}", Instant.now()
        );
        when(outboxStore.claimUnpublishedBatch(10)).thenReturn(List.of(event));
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

        int published = processor.publishNextBatch();

        assertThat(published).isEqualTo(1);
        verify(outboxStore).markPublished(eq(event.id()), any(Instant.class));

        ArgumentCaptor<ProducerRecord<String, String>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafkaTemplate).send(captor.capture());
        ProducerRecord<String, String> sent = captor.getValue();
        assertThat(sent.topic()).isEqualTo("order.events.v1");
        assertThat(sent.key()).isEqualTo(event.aggregateId().toString());
        assertThat(header(sent, "eventId")).isEqualTo(event.id().toString());
        assertThat(header(sent, "eventType")).isEqualTo("OrderCreated");
        assertThat(header(sent, "aggregateId")).isEqualTo(event.aggregateId().toString());
        assertThat(header(sent, "schemaVersion")).isEqualTo("1");
        assertThat(header(sent, "source")).isEqualTo("order-service");

        assertThat(meterRegistry.get("order.outbox.published").tag("eventType", "OrderCreated").counter().count())
                .isEqualTo(1.0);
    }

    @Test
    @SuppressWarnings("unchecked")
    void stopsBatchOnKafkaFailureLeavingFailedAndSubsequentEventsPending() {
        OutboxRecord first = new OutboxRecord(UUID.randomUUID(), "Order", UUID.randomUUID(), "OrderCreated", "{}", Instant.now());
        OutboxRecord second = new OutboxRecord(UUID.randomUUID(), "Order", UUID.randomUUID(), "OrderCancelled", "{}", Instant.now());
        OutboxRecord third = new OutboxRecord(UUID.randomUUID(), "Order", UUID.randomUUID(), "OrderConfirmed", "{}", Instant.now());

        when(outboxStore.claimUnpublishedBatch(10)).thenReturn(List.of(first, second, third));
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("Broker unavailable")));

        int published = processor.publishNextBatch();

        assertThat(published).isEqualTo(1);
        verify(outboxStore).markPublished(eq(first.id()), any(Instant.class));
        verify(outboxStore, never()).markPublished(eq(second.id()), any(Instant.class));
        verify(outboxStore, never()).markPublished(eq(third.id()), any(Instant.class));

        assertThat(meterRegistry.get("order.outbox.published").tag("eventType", "OrderCreated").counter().count())
                .isEqualTo(1.0);
        assertThat(meterRegistry.get("order.outbox.publish.failed").tag("eventType", "OrderCancelled").counter().count())
                .isEqualTo(1.0);
    }

    private static String header(ProducerRecord<String, String> record, String key) {
        return new String(record.headers().lastHeader(key).value(), StandardCharsets.UTF_8);
    }
}
