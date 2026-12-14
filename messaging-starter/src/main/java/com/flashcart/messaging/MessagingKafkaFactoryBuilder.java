package com.flashcart.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.RecordInterceptor;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.kafka.support.serializer.DeserializationException;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.BiConsumer;
import java.util.function.Function;

public class MessagingKafkaFactoryBuilder {

    private final ConsumerFactory<String, String> consumerFactory;
    private final SynchronousDltPublisher dltPublisher;
    private final ConsumerOutageRecoveryCoordinator outageRecoveryCoordinator;
    private final MessagingMetrics metrics;
    private final FlashCartMessagingProperties properties;

    public MessagingKafkaFactoryBuilder(
            ConsumerFactory<String, String> consumerFactory,
            SynchronousDltPublisher dltPublisher,
            ConsumerOutageRecoveryCoordinator outageRecoveryCoordinator,
            MessagingMetrics metrics,
            FlashCartMessagingProperties properties
    ) {
        this.consumerFactory = consumerFactory;
        this.dltPublisher = dltPublisher;
        this.outageRecoveryCoordinator = outageRecoveryCoordinator;
        this.metrics = metrics;
        this.properties = properties;
    }

    public Spec forListener(String listenerId) {
        return new Spec(listenerId);
    }

    public final class Spec {
        private final String listenerId;
        private Function<ConsumerRecord<?, ?>, String> dltTopicResolver;
        private boolean pinPartition = properties.dlt().pinPartition();
        private long dltSendTimeoutMs = properties.dlt().sendTimeoutMs();
        private int maxRetries = properties.retry().maxRetries();
        private long initialIntervalMs = properties.retry().initialIntervalMs();
        private double multiplier = properties.retry().multiplier();
        private long maxIntervalMs = properties.retry().maxIntervalMs();
        private boolean pauseOnOutage = properties.outage().enabled();
        private final List<Class<? extends Exception>> nonRetryableExceptions = new ArrayList<>(List.of(
                NonRetryableMessageException.class,
                IllegalArgumentException.class,
                JsonProcessingException.class,
                DeserializationException.class
        ));
        private BiConsumer<ConsumerRecord<?, ?>, Throwable> onDltPublished = (r, e) -> { };
        private BiConsumer<ConsumerRecord<?, ?>, Throwable> onOutagePaused = (r, e) -> { };

        private Spec(String listenerId) {
            this.listenerId = listenerId;
            this.dltTopicResolver = record -> {
                String mapped = properties.dlt().topicBySource().get(record.topic());
                if (mapped != null && !mapped.isBlank()) {
                    return mapped;
                }
                if (properties.dlt().topic() != null && !properties.dlt().topic().isBlank()) {
                    return properties.dlt().topic();
                }
                return record.topic() + ".DLT";
            };
        }

        public Spec dltTopic(String dltTopic) {
            this.dltTopicResolver = record -> dltTopic;
            return this;
        }

        public Spec dltTopicResolver(Function<ConsumerRecord<?, ?>, String> resolver) {
            this.dltTopicResolver = resolver;
            return this;
        }

        public Spec pinDltPartition(boolean pinPartition) {
            this.pinPartition = pinPartition;
            return this;
        }

        public Spec dltSendTimeoutMs(long dltSendTimeoutMs) {
            this.dltSendTimeoutMs = dltSendTimeoutMs;
            return this;
        }

        public Spec retryBackoff(int maxRetries, long initialIntervalMs, double multiplier, long maxIntervalMs) {
            this.maxRetries = maxRetries;
            this.initialIntervalMs = initialIntervalMs;
            this.multiplier = multiplier;
            this.maxIntervalMs = maxIntervalMs;
            return this;
        }

        public Spec pauseOnOutage(boolean pauseOnOutage) {
            this.pauseOnOutage = pauseOnOutage;
            return this;
        }

        @SafeVarargs
        public final Spec addNotRetryableExceptions(Class<? extends Exception>... exceptionTypes) {
            this.nonRetryableExceptions.addAll(Arrays.asList(exceptionTypes));
            return this;
        }

        public Spec onDltPublished(BiConsumer<ConsumerRecord<?, ?>, Throwable> callback) {
            this.onDltPublished = callback != null ? callback : (r, e) -> { };
            return this;
        }

        public Spec onOutagePaused(BiConsumer<ConsumerRecord<?, ?>, Throwable> callback) {
            this.onOutagePaused = callback != null ? callback : (r, e) -> { };
            return this;
        }

        public DefaultErrorHandler buildErrorHandler() {
            ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(maxRetries);
            backOff.setInitialInterval(initialIntervalMs);
            backOff.setMultiplier(multiplier);
            backOff.setMaxInterval(maxIntervalMs);

            List<Class<? extends Exception>> immutableNonRetryables = List.copyOf(nonRetryableExceptions);
            ConsumerRecordRecoverer recoverer = (record, ex) -> {
                Throwable rootPoison = findNonRetryableCause(ex, immutableNonRetryables);
                if (rootPoison != null) {
                    String targetDlt = dltTopicResolver.apply(record);
                    dltPublisher.publish(record, targetDlt, pinPartition, dltSendTimeoutMs, rootPoison);
                    onDltPublished.accept(record, rootPoison);
                    return;
                }

                // Prolonged infrastructure outage (transient retries exhausted):
                // Never send healthy records to DLT and never commit the source offset.
                if (pauseOnOutage) {
                    outageRecoveryCoordinator.pauseForOutage(listenerId);
                    onOutagePaused.accept(record, ex);
                }
                if (ex instanceof RuntimeException runtimeEx) {
                    throw runtimeEx;
                }
                throw new IllegalStateException(
                        "Prolonged transient failure at topic=" + record.topic()
                                + " partition=" + record.partition()
                                + " offset=" + record.offset()
                                + "; source offset remains uncommitted",
                        ex
                );
            };

            DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, backOff);
            for (Class<? extends Exception> nonRetryable : immutableNonRetryables) {
                errorHandler.addNotRetryableExceptions(nonRetryable);
            }
            errorHandler.setCommitRecovered(true);
            errorHandler.setRetryListeners((record, ex, deliveryAttempt) -> {
                if (record != null && deliveryAttempt >= 1
                        && findNonRetryableCause(ex, immutableNonRetryables) == null) {
                    metrics.recordRetry(record.topic());
                }
            });
            return errorHandler;
        }

        public ConcurrentKafkaListenerContainerFactory<String, String> buildContainerFactory() {
            return buildContainerFactory(buildErrorHandler());
        }

        public ConcurrentKafkaListenerContainerFactory<String, String> buildContainerFactory(
                DefaultErrorHandler errorHandler
        ) {
            ConcurrentKafkaListenerContainerFactory<String, String> factory =
                    new ConcurrentKafkaListenerContainerFactory<>();
            factory.setConsumerFactory(consumerFactory);
            factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);
            factory.getContainerProperties().setObservationEnabled(true);
            factory.setCommonErrorHandler(errorHandler);
            factory.setRecordInterceptor(new MetricsRecordInterceptor(metrics));
            return factory;
        }
    }

    private static Throwable findNonRetryableCause(
            Throwable throwable,
            List<Class<? extends Exception>> nonRetryableTypes
    ) {
        Throwable current = throwable;
        while (current != null) {
            for (Class<? extends Exception> type : nonRetryableTypes) {
                if (type.isInstance(current)) {
                    return current;
                }
            }
            current = current.getCause();
        }
        return null;
    }

    private static final class MetricsRecordInterceptor implements RecordInterceptor<String, String> {

        private final MessagingMetrics metrics;
        private final ThreadLocal<Long> startNanos = new ThreadLocal<>();

        private MetricsRecordInterceptor(MessagingMetrics metrics) {
            this.metrics = metrics;
        }

        @Override
        public ConsumerRecord<String, String> intercept(
                ConsumerRecord<String, String> record,
                Consumer<String, String> consumer
        ) {
            startNanos.set(System.nanoTime());
            return record;
        }

        @Override
        public void success(ConsumerRecord<String, String> record, Consumer<String, String> consumer) {
            Long started = startNanos.get();
            startNanos.remove();
            long elapsed = started != null ? Math.max(0L, System.nanoTime() - started) : -1L;
            metrics.recordProcessed(record.topic(), "processed", elapsed);
            metrics.recordConsumerLag(record.topic(), record.timestamp());
        }

        @Override
        public void failure(
                ConsumerRecord<String, String> record,
                Exception exception,
                Consumer<String, String> consumer
        ) {
            Long started = startNanos.get();
            startNanos.remove();
            long elapsed = started != null ? Math.max(0L, System.nanoTime() - started) : -1L;
            metrics.recordProcessed(record.topic(), "error", elapsed);
        }
    }
}
