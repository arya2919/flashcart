package com.flashcart.messaging;

import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.MicrometerConsumerListener;
import org.springframework.scheduling.annotation.EnableScheduling;

import java.util.HashMap;
import java.util.Map;

@AutoConfiguration(afterName = {
        "org.springframework.boot.autoconfigure.jdbc.JdbcTemplateAutoConfiguration",
        "org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration",
        "org.springframework.boot.actuate.autoconfigure.metrics.MetricsAutoConfiguration",
        "org.springframework.boot.actuate.autoconfigure.metrics.CompositeMeterRegistryAutoConfiguration",
        "org.springframework.boot.actuate.autoconfigure.metrics.export.simple.SimpleMetricsExportAutoConfiguration"
})
@ConditionalOnClass(KafkaTemplate.class)
@ConditionalOnProperty(name = "flashcart.messaging.enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(FlashCartMessagingProperties.class)
public class MessagingAutoConfiguration {

    private static final Logger log = LoggerFactory.getLogger(MessagingAutoConfiguration.class);

    @Bean
    @ConditionalOnBean(MeterRegistry.class)
    @ConditionalOnMissingBean
    public MessagingMetrics messagingMetrics(MeterRegistry meterRegistry) {
        return new MessagingMetrics(meterRegistry);
    }

    @Bean
    @ConditionalOnBean({KafkaTemplate.class, MessagingMetrics.class})
    @ConditionalOnMissingBean
    public SynchronousDltPublisher synchronousDltPublisher(
            KafkaTemplate<String, String> kafkaTemplate,
            MessagingMetrics messagingMetrics
    ) {
        return new SynchronousDltPublisher(kafkaTemplate, messagingMetrics);
    }

    @Bean
    @ConditionalOnBean(MessagingMetrics.class)
    @ConditionalOnMissingBean
    public ConsumerOutageRecoveryCoordinator consumerOutageRecoveryCoordinator(
            ObjectProvider<KafkaListenerEndpointRegistry> listenerRegistryProvider,
            ObjectProvider<ConsumerHealthProbe> healthProbeProvider,
            MessagingMetrics messagingMetrics
    ) {
        return new ConsumerOutageRecoveryCoordinator(
                listenerRegistryProvider,
                healthProbeProvider,
                messagingMetrics
        );
    }

    @Bean
    @ConditionalOnBean({
            ConsumerFactory.class,
            SynchronousDltPublisher.class,
            ConsumerOutageRecoveryCoordinator.class,
            MessagingMetrics.class
    })
    @ConditionalOnMissingBean
    public MessagingKafkaFactoryBuilder messagingKafkaFactoryBuilder(
            ConsumerFactory<String, String> consumerFactory,
            SynchronousDltPublisher dltPublisher,
            ConsumerOutageRecoveryCoordinator outageRecoveryCoordinator,
            MessagingMetrics messagingMetrics,
            FlashCartMessagingProperties properties
    ) {
        return new MessagingKafkaFactoryBuilder(
                consumerFactory,
                dltPublisher,
                outageRecoveryCoordinator,
                messagingMetrics,
                properties
        );
    }

    @Bean
    public static BeanPostProcessor flashCartKafkaClientCustomizerPostProcessor(
            ObjectProvider<FlashCartMessagingProperties> propertiesProvider,
            ObjectProvider<MeterRegistry> meterRegistryProvider
    ) {
        return new BeanPostProcessor() {
            @Override
            public Object postProcessAfterInitialization(Object bean, String beanName) throws BeansException {
                if (bean instanceof DefaultKafkaProducerFactory<?, ?> producerFactory) {
                    FlashCartMessagingProperties props = propertiesProvider.getIfAvailable(FlashCartMessagingProperties::defaults);
                    if (props.producer().enforceSafeDefaults()) {
                        applySafeProducerDefaults(producerFactory, props.producer());
                    }
                }
                if (bean instanceof DefaultKafkaConsumerFactory<?, ?> consumerFactory) {
                    MeterRegistry registry = meterRegistryProvider.getIfAvailable();
                    if (registry != null) {
                        boolean alreadyRegistered = consumerFactory.getListeners().stream()
                                .anyMatch(MicrometerConsumerListener.class::isInstance);
                        if (!alreadyRegistered) {
                            @SuppressWarnings("unchecked")
                            DefaultKafkaConsumerFactory<Object, Object> typed =
                                    (DefaultKafkaConsumerFactory<Object, Object>) consumerFactory;
                            typed.addListener(new MicrometerConsumerListener<>(registry));
                        }
                    }
                }
                return bean;
            }
        };
    }

    private static void applySafeProducerDefaults(
            DefaultKafkaProducerFactory<?, ?> producerFactory,
            FlashCartMessagingProperties.Producer producerProps
    ) {
        Map<String, Object> existing = producerFactory.getConfigurationProperties();
        Map<String, Object> updates = new HashMap<>();

        if (!existing.containsKey(ProducerConfig.ACKS_CONFIG)) {
            updates.put(ProducerConfig.ACKS_CONFIG, "all");
        }
        if (!existing.containsKey(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG)) {
            updates.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        }
        if (!existing.containsKey(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG)) {
            updates.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, producerProps.requestTimeoutMs());
        }
        if (!existing.containsKey(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG)) {
            updates.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, producerProps.deliveryTimeoutMs());
        }
        if (!existing.containsKey(ProducerConfig.MAX_BLOCK_MS_CONFIG)) {
            updates.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, producerProps.maxBlockMs());
        }
        Object inFlight = existing.get(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION);
        if (inFlight == null) {
            updates.put(
                    ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION,
                    producerProps.maxInFlightRequestsPerConnection()
            );
        }

        if (!updates.isEmpty()) {
            producerFactory.updateConfigs(updates);
            log.debug("Applied FlashCart safe Kafka producer defaults: {}", updates.keySet());
        }
    }

    @Configuration
    @ConditionalOnClass(JdbcTemplate.class)
    static class JdbcMessagingExtensionsConfig {

        @Bean
        @ConditionalOnBean(JdbcTemplate.class)
        @ConditionalOnMissingBean(ConsumerHealthProbe.class)
        public ConsumerHealthProbe jdbcConsumerHealthProbe(JdbcTemplate jdbcTemplate) {
            return new JdbcConsumerHealthProbe(jdbcTemplate);
        }

        @Bean
        @ConditionalOnBean(JdbcTemplate.class)
        @ConditionalOnMissingBean
        public TransactionalInboxHelper transactionalInboxHelper(JdbcTemplate jdbcTemplate) {
            return new TransactionalInboxHelper(jdbcTemplate);
        }
    }

    @Configuration
    @EnableScheduling
    @ConditionalOnProperty(name = "flashcart.messaging.outage.enabled", havingValue = "true", matchIfMissing = true)
    static class MessagingOutageSchedulingConfig {
    }
}
