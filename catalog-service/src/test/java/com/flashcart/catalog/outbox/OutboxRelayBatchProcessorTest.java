package com.flashcart.catalog.outbox;

import com.flashcart.catalog.domain.OutboxEventEntity;
import com.flashcart.catalog.repository.OutboxEventRepository;
import com.flashcart.common.event.catalog.CatalogEventContract;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OutboxRelayBatchProcessorTest {

    @Mock
    private OutboxEventRepository outboxEventRepository;

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    private SimpleMeterRegistry meterRegistry;
    private OutboxRelayBatchProcessor batchProcessor;

    @BeforeEach
    void setUp() {
        meterRegistry = new SimpleMeterRegistry();
        OutboxProperties properties = new OutboxProperties(
                new OutboxProperties.Relay(true, 1000L, 10, 200L, 30),
                new OutboxProperties.Topic(CatalogEventContract.TOPIC_PRODUCT_V1, 3, 1, true)
        );
        OutboxMetrics outboxMetrics = new OutboxMetrics(meterRegistry, outboxEventRepository);
        batchProcessor = new OutboxRelayBatchProcessor(outboxEventRepository, kafkaTemplate, properties, outboxMetrics);
    }

    @Test
    void emptyBatchReturnsZeroWithoutInvokingKafka() {
        when(outboxEventRepository.claimUnpublishedBatch(10)).thenReturn(List.of());

        int published = batchProcessor.publishNextBatch();

        assertThat(published).isZero();
        verifyNoInteractions(kafkaTemplate);
    }

    @Test
    void successfulPublicationPreservesKeyVerbatimPayloadHeadersAndMarksPublished() {
        UUID eventId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();
        String rawJson = "{\"eventId\":\"" + eventId + "\",\"eventType\":\"ProductCreated\"}";
        OutboxEventEntity event = new OutboxEventEntity(
                eventId, CatalogEventContract.AGGREGATE_TYPE_PRODUCT, productId,
                CatalogEventContract.EVENT_PRODUCT_CREATED, rawJson, Instant.now()
        );

        when(outboxEventRepository.claimUnpublishedBatch(10)).thenReturn(List.of(event));
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

        int published = batchProcessor.publishNextBatch();

        assertThat(published).isEqualTo(1);
        assertThat(event.getPublishedAt()).isNotNull();

        @SuppressWarnings("unchecked")
        ArgumentCaptor<ProducerRecord<String, String>> recordCaptor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafkaTemplate).send(recordCaptor.capture());

        ProducerRecord<String, String> sent = recordCaptor.getValue();
        assertThat(sent.topic()).isEqualTo(CatalogEventContract.TOPIC_PRODUCT_V1);
        assertThat(sent.key()).isEqualTo(productId.toString());
        assertThat(sent.value()).isEqualTo(rawJson);
        assertThat(headerValue(sent, "eventId")).isEqualTo(eventId.toString());
        assertThat(headerValue(sent, "eventType")).isEqualTo(CatalogEventContract.EVENT_PRODUCT_CREATED);
        assertThat(headerValue(sent, "aggregateId")).isEqualTo(productId.toString());
        assertThat(headerValue(sent, "schemaVersion")).isEqualTo("1");
        assertThat(headerValue(sent, "source")).isEqualTo(CatalogEventContract.SOURCE_CATALOG_SERVICE);

        assertThat(meterRegistry.get(OutboxMetrics.METRIC_PUBLISHED)
                .tag("eventType", CatalogEventContract.EVENT_PRODUCT_CREATED)
                .counter().count()).isEqualTo(1.0);
    }

    @Test
    void sendFailureLeavesPublishedAtNullAndIncrementsFailureMetric() {
        OutboxEventEntity event = sampleEvent(CatalogEventContract.EVENT_PRODUCT_UPDATED);
        CompletableFuture<SendResult<String, String>> failedFuture = new CompletableFuture<>();
        failedFuture.completeExceptionally(new RuntimeException("broker down"));

        when(outboxEventRepository.claimUnpublishedBatch(10)).thenReturn(List.of(event));
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(failedFuture);

        int published = batchProcessor.publishNextBatch();

        assertThat(published).isZero();
        assertThat(event.getPublishedAt()).isNull();
        assertThat(meterRegistry.get(OutboxMetrics.METRIC_PUBLISH_FAILED)
                .tag("eventType", CatalogEventContract.EVENT_PRODUCT_UPDATED)
                .counter().count()).isEqualTo(1.0);
        assertThat(meterRegistry.find(OutboxMetrics.METRIC_PUBLISHED).counter()).isNull();
    }

    @Test
    void sendTimeoutLeavesPublishedAtNullAndIncrementsFailureMetric() throws Exception {
        OutboxEventEntity event = sampleEvent(CatalogEventContract.EVENT_PRODUCT_CREATED);
        @SuppressWarnings("unchecked")
        CompletableFuture<SendResult<String, String>> timingOutFuture = mock(CompletableFuture.class);
        when(timingOutFuture.get(200L, TimeUnit.MILLISECONDS)).thenThrow(new TimeoutException("timed out"));

        when(outboxEventRepository.claimUnpublishedBatch(10)).thenReturn(List.of(event));
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(timingOutFuture);

        int published = batchProcessor.publishNextBatch();

        assertThat(published).isZero();
        assertThat(event.getPublishedAt()).isNull();
        assertThat(meterRegistry.get(OutboxMetrics.METRIC_PUBLISH_FAILED)
                .tag("eventType", CatalogEventContract.EVENT_PRODUCT_CREATED)
                .counter().count()).isEqualTo(1.0);
    }

    @Test
    void interruptedSendPreservesInterruptFlagAndLeavesEventPending() throws Exception {
        OutboxEventEntity event = sampleEvent(CatalogEventContract.EVENT_PRODUCT_DEACTIVATED);
        @SuppressWarnings("unchecked")
        CompletableFuture<SendResult<String, String>> interruptedFuture = mock(CompletableFuture.class);
        when(interruptedFuture.get(200L, TimeUnit.MILLISECONDS)).thenThrow(new InterruptedException("interrupted"));

        when(outboxEventRepository.claimUnpublishedBatch(10)).thenReturn(List.of(event));
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(interruptedFuture);

        try {
            int published = batchProcessor.publishNextBatch();
            assertThat(published).isZero();
            assertThat(event.getPublishedAt()).isNull();
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
            assertThat(meterRegistry.get(OutboxMetrics.METRIC_PUBLISH_FAILED)
                    .tag("eventType", CatalogEventContract.EVENT_PRODUCT_DEACTIVATED)
                    .counter().count()).isEqualTo(1.0);
        } finally {
            // Clear interrupt status so JUnit worker thread is clean for subsequent tests
            Thread.interrupted();
        }
    }

    @Test
    void partialBatchFailureMarksAckedEventsAndBreaksLeavingRemainingPending() {
        OutboxEventEntity first = sampleEvent(CatalogEventContract.EVENT_PRODUCT_CREATED);
        OutboxEventEntity second = sampleEvent(CatalogEventContract.EVENT_PRODUCT_UPDATED);
        OutboxEventEntity third = sampleEvent(CatalogEventContract.EVENT_PRODUCT_DEACTIVATED);

        CompletableFuture<SendResult<String, String>> failedSecond = new CompletableFuture<>();
        failedSecond.completeExceptionally(new RuntimeException("broker timeout"));

        when(outboxEventRepository.claimUnpublishedBatch(10)).thenReturn(List.of(first, second, third));
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)))
                .thenReturn(failedSecond);

        int published = batchProcessor.publishNextBatch();

        assertThat(published).isEqualTo(1);
        assertThat(first.getPublishedAt()).isNotNull();
        assertThat(second.getPublishedAt()).isNull();
        assertThat(third.getPublishedAt()).isNull();
        verify(kafkaTemplate, times(2)).send(any(ProducerRecord.class));
        assertThat(meterRegistry.get(OutboxMetrics.METRIC_PUBLISHED)
                .tag("eventType", CatalogEventContract.EVENT_PRODUCT_CREATED)
                .counter().count()).isEqualTo(1.0);
        assertThat(meterRegistry.get(OutboxMetrics.METRIC_PUBLISH_FAILED)
                .tag("eventType", CatalogEventContract.EVENT_PRODUCT_UPDATED)
                .counter().count()).isEqualTo(1.0);
    }

    @Test
    void disabledConfigurationOmitsSchedulerAndTopicBeans() {
        ApplicationContextRunner runner = new ApplicationContextRunner()
                .withUserConfiguration(RelayBeanToggleTestConfig.class, OutboxKafkaConfig.class, OutboxRelayScheduler.class);

        runner.withPropertyValues(
                "flashcart.outbox.relay.enabled=false",
                "flashcart.outbox.topic.auto-create=false"
        ).run(ctx -> {
            assertThat(ctx).doesNotHaveBean(OutboxRelayScheduler.class);
            assertThat(ctx).doesNotHaveBean(NewTopic.class);
        });

        runner.withPropertyValues(
                "flashcart.outbox.relay.enabled=true",
                "flashcart.outbox.topic.auto-create=true"
        ).run(ctx -> {
            assertThat(ctx).hasSingleBean(OutboxRelayScheduler.class);
            assertThat(ctx).hasSingleBean(NewTopic.class);
            assertThat(ctx.getBean(NewTopic.class).name()).isEqualTo(CatalogEventContract.TOPIC_PRODUCT_V1);
        });
    }

    private OutboxEventEntity sampleEvent(String eventType) {
        UUID eventId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();
        return new OutboxEventEntity(
                eventId,
                CatalogEventContract.AGGREGATE_TYPE_PRODUCT,
                productId,
                eventType,
                "{\"eventId\":\"" + eventId + "\",\"eventType\":\"" + eventType + "\"}",
                Instant.now()
        );
    }

    private String headerValue(ProducerRecord<String, String> record, String key) {
        return new String(record.headers().lastHeader(key).value(), StandardCharsets.UTF_8);
    }

    @Configuration
    @EnableConfigurationProperties(OutboxProperties.class)
    static class RelayBeanToggleTestConfig {
        @Bean
        OutboxRelayBatchProcessor outboxRelayBatchProcessor() {
            return mock(OutboxRelayBatchProcessor.class);
        }
    }
}
