package com.flashcart.outbox;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

public class OutboxRelayProcessor {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelayProcessor.class);
    private static final long COMMIT_HEADROOM_SECONDS = 2L;

    private final OutboxStore outboxStore;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final OutboxRelayProperties properties;
    private final OutboxTopicResolver topicResolver;
    private final OutboxHeaderCustomizer headerCustomizer;
    private final Consumer<String> onPublished;
    private final Consumer<String> onPublishFailed;
    private final OutboxTraceContext traceContext;
    private final TransactionTemplate transactionTemplate;

    public OutboxRelayProcessor(
            OutboxStore outboxStore,
            KafkaTemplate<String, String> kafkaTemplate,
            PlatformTransactionManager transactionManager,
            OutboxRelayProperties properties,
            OutboxTopicResolver topicResolver,
            OutboxHeaderCustomizer headerCustomizer,
            OutboxRelayMetrics metrics
    ) {
        this(
                outboxStore,
                kafkaTemplate,
                transactionManager,
                properties,
                topicResolver,
                headerCustomizer,
                metrics::recordEventPublished,
                metrics::recordPublishFailure,
                OutboxTraceContext.noop()
        );
    }

    public OutboxRelayProcessor(
            OutboxStore outboxStore,
            KafkaTemplate<String, String> kafkaTemplate,
            PlatformTransactionManager transactionManager,
            OutboxRelayProperties properties,
            OutboxTopicResolver topicResolver,
            OutboxHeaderCustomizer headerCustomizer,
            OutboxRelayMetrics metrics,
            OutboxTraceContext traceContext
    ) {
        this(
                outboxStore,
                kafkaTemplate,
                transactionManager,
                properties,
                topicResolver,
                headerCustomizer,
                metrics::recordEventPublished,
                metrics::recordPublishFailure,
                traceContext
        );
    }

    public OutboxRelayProcessor(
            OutboxStore outboxStore,
            KafkaTemplate<String, String> kafkaTemplate,
            PlatformTransactionManager transactionManager,
            OutboxRelayProperties properties,
            OutboxTopicResolver topicResolver,
            OutboxHeaderCustomizer headerCustomizer,
            Consumer<String> onPublished,
            Consumer<String> onPublishFailed
    ) {
        this(
                outboxStore,
                kafkaTemplate,
                transactionManager,
                properties,
                topicResolver,
                headerCustomizer,
                onPublished,
                onPublishFailed,
                OutboxTraceContext.noop()
        );
    }

    public OutboxRelayProcessor(
            OutboxStore outboxStore,
            KafkaTemplate<String, String> kafkaTemplate,
            PlatformTransactionManager transactionManager,
            OutboxRelayProperties properties,
            OutboxTopicResolver topicResolver,
            OutboxHeaderCustomizer headerCustomizer,
            Consumer<String> onPublished,
            Consumer<String> onPublishFailed,
            OutboxTraceContext traceContext
    ) {
        this.outboxStore = outboxStore;
        this.kafkaTemplate = kafkaTemplate;
        this.properties = properties;
        this.topicResolver = topicResolver;
        this.headerCustomizer = headerCustomizer;
        this.onPublished = onPublished;
        this.onPublishFailed = onPublishFailed;
        this.traceContext = traceContext != null ? traceContext : OutboxTraceContext.noop();
        if (transactionManager != null) {
            TransactionTemplate tt = new TransactionTemplate(transactionManager);
            tt.setTimeout(properties.relay().transactionTimeoutSeconds());
            this.transactionTemplate = tt;
        } else {
            this.transactionTemplate = null;
        }
    }

    public int publishNextBatch() {
        if (transactionTemplate == null) {
            return publishBatchInCurrentTransaction();
        }
        Integer count = transactionTemplate.execute(tx -> publishBatchInCurrentTransaction());
        return count != null ? count : 0;
    }

    public int publishBatchInCurrentTransaction() {
        List<OutboxRecord> batch = outboxStore.claimUnpublishedBatch(properties.relay().batchSize());
        if (batch.isEmpty()) {
            return 0;
        }

        long maxBatchSeconds = Math.max(1L, properties.relay().transactionTimeoutSeconds() - COMMIT_HEADROOM_SECONDS);
        long batchDeadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(maxBatchSeconds);
        int publishedCount = 0;

        for (OutboxRecord event : batch) {
            long remainingMs = TimeUnit.NANOSECONDS.toMillis(batchDeadlineNanos - System.nanoTime());
            if (remainingMs <= 0) {
                log.warn(
                        "Outbox relay batch time budget exhausted after publishing {} of {} events; remaining events stay pending",
                        publishedCount, batch.size()
                );
                break;
            }

            ProducerRecord<String, String> record = buildRecord(event);
            try (OutboxTraceContext.RelaySpanScope spanScope = traceContext.startRelayProducerSpan(event, record)) {
                try {
                    var sendFuture = kafkaTemplate.send(record);
                    long postSendRemainingMs = TimeUnit.NANOSECONDS.toMillis(batchDeadlineNanos - System.nanoTime());
                    long effectiveTimeoutMs = Math.min(properties.relay().sendTimeoutMs(), Math.max(1L, postSendRemainingMs));
                    sendFuture.get(effectiveTimeoutMs, TimeUnit.MILLISECONDS);
                    outboxStore.markPublished(event.id(), Instant.now());
                    onPublished.accept(event.eventType());
                    publishedCount++;
                    log.debug(
                            "Published outbox event eventId={} eventType={} aggregateId={} topic={}",
                            event.id(), event.eventType(), event.aggregateId(), record.topic()
                    );
                } catch (InterruptedException ex) {
                    spanScope.recordError(ex);
                    Thread.currentThread().interrupt();
                    onPublishFailed.accept(event.eventType());
                    log.warn(
                            "Outbox relay interrupted while publishing eventId={} eventType={} aggregateId={}; leaving pending",
                            event.id(), event.eventType(), event.aggregateId(), ex
                    );
                    break;
                } catch (TimeoutException | ExecutionException | KafkaException | org.springframework.kafka.KafkaException ex) {
                    spanScope.recordError(ex);
                    onPublishFailed.accept(event.eventType());
                    log.error(
                            "Failed to publish outbox event eventId={} eventType={} aggregateId={} topic={}; leaving pending for retry",
                            event.id(), event.eventType(), event.aggregateId(), record.topic(), ex
                    );
                    break;
                }
            }
        }

        if (publishedCount > 0) {
            log.info(
                    "Outbox relay batch completed publishedCount={} claimedBatchSize={}",
                    publishedCount, batch.size()
            );
        }
        return publishedCount;
    }

    private ProducerRecord<String, String> buildRecord(OutboxRecord event) {
        String topic = topicResolver.resolveTopic(event);
        ProducerRecord<String, String> record = new ProducerRecord<>(
                topic,
                event.aggregateId().toString(),
                event.payload()
        );
        headerCustomizer.customize(event, record.headers());
        return record;
    }
}
