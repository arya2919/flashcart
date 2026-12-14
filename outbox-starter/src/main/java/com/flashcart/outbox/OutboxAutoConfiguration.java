package com.flashcart.outbox;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.transaction.PlatformTransactionManager;

@AutoConfiguration(afterName = {
        "org.springframework.boot.autoconfigure.jdbc.JdbcTemplateAutoConfiguration",
        "org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration",
        "org.springframework.boot.autoconfigure.transaction.TransactionAutoConfiguration",
        "org.springframework.boot.actuate.autoconfigure.metrics.MetricsAutoConfiguration",
        "org.springframework.boot.actuate.autoconfigure.metrics.CompositeMeterRegistryAutoConfiguration",
        "org.springframework.boot.actuate.autoconfigure.metrics.export.simple.SimpleMetricsExportAutoConfiguration"
})
@ConditionalOnClass({JdbcTemplate.class, KafkaTemplate.class})
@EnableConfigurationProperties(OutboxRelayProperties.class)
public class OutboxAutoConfiguration {

    @Bean
    @ConditionalOnBean(JdbcTemplate.class)
    @ConditionalOnMissingBean(OutboxStore.class)
    public OutboxStore jdbcOutboxStore(JdbcTemplate jdbcTemplate) {
        return new JdbcOutboxStore(jdbcTemplate);
    }

    @Bean
    @ConditionalOnMissingBean(OutboxTopicResolver.class)
    public OutboxTopicResolver outboxTopicResolver(OutboxRelayProperties properties) {
        return OutboxTopicResolver.fromProperties(properties);
    }

    @Bean
    @ConditionalOnMissingBean(OutboxHeaderCustomizer.class)
    public OutboxHeaderCustomizer outboxHeaderCustomizer(OutboxRelayProperties properties) {
        return OutboxHeaderCustomizer.standard(properties.source(), properties.schemaVersion());
    }

    @Bean
    @ConditionalOnBean({MeterRegistry.class, OutboxStore.class})
    @ConditionalOnMissingBean(name = {"outboxMetrics", "outboxRelayMetrics"})
    public OutboxRelayMetrics outboxRelayMetrics(
            MeterRegistry meterRegistry,
            OutboxStore outboxStore,
            OutboxRelayProperties properties
    ) {
        return new OutboxRelayMetrics(meterRegistry, outboxStore, properties.metrics().prefix());
    }

    @Bean
    @ConditionalOnMissingBean(OutboxTraceContext.class)
    public OutboxTraceContext outboxTraceContext(
            ObjectProvider<Tracer> tracerProvider,
            ObjectProvider<Propagator> propagatorProvider
    ) {
        return new OutboxTraceContext(
                tracerProvider.getIfAvailable(),
                propagatorProvider.getIfAvailable()
        );
    }

    @Bean
    @ConditionalOnBean({OutboxStore.class, KafkaTemplate.class, PlatformTransactionManager.class, OutboxRelayMetrics.class})
    @ConditionalOnMissingBean(OutboxRelayProcessor.class)
    public OutboxRelayProcessor outboxRelayProcessor(
            OutboxStore outboxStore,
            KafkaTemplate<String, String> kafkaTemplate,
            PlatformTransactionManager transactionManager,
            OutboxRelayProperties properties,
            OutboxTopicResolver topicResolver,
            OutboxHeaderCustomizer headerCustomizer,
            OutboxRelayMetrics metrics,
            OutboxTraceContext traceContext
    ) {
        return new OutboxRelayProcessor(
                outboxStore,
                kafkaTemplate,
                transactionManager,
                properties,
                topicResolver,
                headerCustomizer,
                metrics,
                traceContext
        );
    }

    @Bean
    @ConditionalOnBean(OutboxRelayProcessor.class)
    @ConditionalOnProperty(name = "flashcart.outbox.relay.enabled", havingValue = "true", matchIfMissing = true)
    @ConditionalOnMissingBean(name = {"outboxRelayScheduler", "outboxRelayPollingScheduler"})
    public OutboxRelayPollingScheduler outboxRelayPollingScheduler(OutboxRelayProcessor processor) {
        return new OutboxRelayPollingScheduler(processor);
    }

    @Bean
    @ConditionalOnExpression("'${flashcart.outbox.topic.auto-create:true}' == 'true' and !'${flashcart.outbox.topic.name:}'.isEmpty()")
    @ConditionalOnMissingBean(NewTopic.class)
    public NewTopic outboxDefaultTopic(OutboxRelayProperties properties) {
        return TopicBuilder.name(properties.topic().name())
                .partitions(properties.topic().partitions())
                .replicas(properties.topic().replicas())
                .build();
    }

    @Configuration
    @EnableScheduling
    @ConditionalOnProperty(name = "flashcart.outbox.relay.enabled", havingValue = "true", matchIfMissing = true)
    static class OutboxStarterSchedulingConfig {
    }
}
