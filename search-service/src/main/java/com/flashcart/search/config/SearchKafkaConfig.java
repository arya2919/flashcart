package com.flashcart.search.config;

import com.flashcart.messaging.ConsumerHealthProbe;
import com.flashcart.messaging.ConsumerOutageRecoveryCoordinator;
import com.flashcart.messaging.FlashCartMessagingProperties;
import com.flashcart.messaging.MessagingKafkaFactoryBuilder;
import com.flashcart.messaging.MessagingMetrics;
import com.flashcart.messaging.SynchronousDltPublisher;
import com.flashcart.search.consumer.ConsumerOutageRecoveryManager;
import com.flashcart.search.consumer.NonRetryableEventException;
import com.flashcart.search.consumer.ProductEventKafkaListener;
import com.flashcart.search.index.ElasticsearchHealthIndicator;
import com.flashcart.search.index.ElasticsearchIndexBootstrapper;
import com.flashcart.search.metrics.SearchIndexerMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.scheduling.annotation.EnableScheduling;

import java.nio.charset.StandardCharsets;

@Configuration
public class SearchKafkaConfig {

    @Bean
    @ConditionalOnProperty(name = "spring.kafka.admin.auto-create", havingValue = "true", matchIfMissing = true)
    public NewTopic catalogProductDltTopic(SearchProperties properties) {
        return TopicBuilder.name(properties.kafka().dltTopic())
                .partitions(properties.kafka().dltPartitions())
                .replicas(properties.kafka().dltReplicas())
                .build();
    }

    @Bean
    public ConsumerHealthProbe elasticsearchConsumerHealthProbe(
            ElasticsearchHealthIndicator healthIndicator,
            ElasticsearchIndexBootstrapper bootstrapper
    ) {
        return new ConsumerHealthProbe() {
            @Override
            public boolean isHealthy() {
                return healthIndicator.isHealthy();
            }

            @Override
            public void prepareBeforeResume() throws Exception {
                bootstrapper.ensureIndexAndAliasReady();
            }
        };
    }

    @Bean
    public DefaultErrorHandler searchKafkaErrorHandler(
            MessagingKafkaFactoryBuilder factoryBuilder,
            SearchProperties properties,
            SearchIndexerMetrics metrics
    ) {
        return factoryBuilder.forListener(ProductEventKafkaListener.LISTENER_ID)
                .dltTopic(properties.kafka().dltTopic())
                .pinDltPartition(false)
                .dltSendTimeoutMs(properties.kafka().dltSendTimeoutMs())
                .retryBackoff(
                        properties.kafka().retry().maxRetries(),
                        properties.kafka().retry().initialIntervalMs(),
                        properties.kafka().retry().multiplier(),
                        properties.kafka().retry().maxIntervalMs()
                )
                .addNotRetryableExceptions(NonRetryableEventException.class)
                .onDltPublished((record, cause) ->
                        metrics.recordEventProcessed(extractHeader(record, "eventType"), "dlt"))
                .onOutagePaused((record, cause) -> metrics.recordInfrastructurePause())
                .buildErrorHandler();
    }

    /**
     * Compatibility factory method for direct unit-test invocation without a Spring container.
     */
    public DefaultErrorHandler searchKafkaErrorHandler(
            KafkaTemplate<String, String> kafkaTemplate,
            SearchProperties properties,
            ConsumerOutageRecoveryManager outageRecoveryManager,
            SearchIndexerMetrics metrics
    ) {
        MessagingMetrics fallbackMetrics = new MessagingMetrics(new SimpleMeterRegistry());
        SynchronousDltPublisher dltPublisher = new SynchronousDltPublisher(kafkaTemplate, fallbackMetrics);
        MessagingKafkaFactoryBuilder builder = new MessagingKafkaFactoryBuilder(
                null,
                dltPublisher,
                new ConsumerOutageRecoveryCoordinator(null, null, fallbackMetrics) {
                    @Override
                    public void pauseForOutage(String listenerId) {
                        if (outageRecoveryManager != null) {
                            outageRecoveryManager.pauseForOutage(listenerId);
                        }
                    }
                },
                fallbackMetrics,
                FlashCartMessagingProperties.defaults()
        );
        return searchKafkaErrorHandler(builder, properties, metrics);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> productEventKafkaListenerContainerFactory(
            MessagingKafkaFactoryBuilder factoryBuilder,
            DefaultErrorHandler searchKafkaErrorHandler
    ) {
        return factoryBuilder.forListener(ProductEventKafkaListener.LISTENER_ID)
                .buildContainerFactory(searchKafkaErrorHandler);
    }

    private static String extractHeader(ConsumerRecord<?, ?> record, String headerName) {
        Header header = record.headers().lastHeader(headerName);
        if (header == null || header.value() == null) {
            return "UNKNOWN";
        }
        return new String(header.value(), StandardCharsets.UTF_8);
    }

    @Configuration
    @EnableScheduling
    @ConditionalOnProperty(name = "flashcart.search.kafka.recovery.enabled", havingValue = "true", matchIfMissing = true)
    static class SearchRecoverySchedulingConfig {
    }
}
