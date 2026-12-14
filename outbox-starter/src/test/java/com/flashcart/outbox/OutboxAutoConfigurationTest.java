package com.flashcart.outbox;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.PlatformTransactionManager;

import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class OutboxAutoConfigurationTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(OutboxAutoConfiguration.class))
            .withUserConfiguration(BaseInfraConfig.class);

    @Test
    void autoConfiguresAllOutboxBeansAndRegistersPendingGauge() {
        contextRunner
                .withPropertyValues(
                        "flashcart.outbox.topic.name=order.events.v1",
                        "flashcart.outbox.source=order-service",
                        "flashcart.outbox.metrics.prefix=order.outbox",
                        "flashcart.outbox.topics.OrderCreated=order.created.v1",
                        "flashcart.outbox.topics.Order=order.aggregate.v1"
                )
                .run(ctx -> {
                    assertThat(ctx).hasSingleBean(OutboxStore.class);
                    assertThat(ctx).hasSingleBean(OutboxTopicResolver.class);
                    assertThat(ctx).hasSingleBean(OutboxHeaderCustomizer.class);
                    assertThat(ctx).hasSingleBean(OutboxRelayMetrics.class);
                    assertThat(ctx).hasSingleBean(OutboxRelayProcessor.class);
                    assertThat(ctx).hasSingleBean(OutboxRelayPollingScheduler.class);
                    assertThat(ctx).hasSingleBean(NewTopic.class);
                    assertThat(ctx.getBean(NewTopic.class).name()).isEqualTo("order.events.v1");

                    OutboxTopicResolver resolver = ctx.getBean(OutboxTopicResolver.class);
                    assertThat(resolver.resolveTopic(sampleRecord("Order", "OrderCreated"))).isEqualTo("order.created.v1");
                    assertThat(resolver.resolveTopic(sampleRecord("Order", "OrderCancelled"))).isEqualTo("order.aggregate.v1");
                    assertThat(resolver.resolveTopic(sampleRecord("Payment", "PaymentCaptured"))).isEqualTo("order.events.v1");

                    MeterRegistry registry = ctx.getBean(MeterRegistry.class);
                    assertThat(registry.find(OutboxRelayMetrics.METRIC_PENDING_EVENTS).gauge()).isNotNull();
                    assertThat(registry.find(OutboxRelayMetrics.METRIC_OLDEST_PENDING_AGE).gauge()).isNotNull();
                });
    }

    @Test
    void disablesSchedulerAndTopicCreationWhenConfiguredFalse() {
        contextRunner
                .withPropertyValues(
                        "flashcart.outbox.relay.enabled=false",
                        "flashcart.outbox.topic.auto-create=false",
                        "flashcart.outbox.topic.name=order.events.v1"
                )
                .run(ctx -> {
                    assertThat(ctx).hasSingleBean(OutboxRelayProcessor.class);
                    assertThat(ctx).doesNotHaveBean(OutboxRelayPollingScheduler.class);
                    assertThat(ctx).doesNotHaveBean(NewTopic.class);
                });
    }

    @Test
    void respectsCustomTopicResolverOverride() {
        contextRunner
                .withUserConfiguration(CustomResolverConfig.class)
                .withPropertyValues("flashcart.outbox.relay.enabled=false")
                .run(ctx -> {
                    OutboxTopicResolver resolver = ctx.getBean(OutboxTopicResolver.class);
                    assertThat(resolver.resolveTopic(sampleRecord("Order", "OrderCreated"))).isEqualTo("custom.topic");
                });
    }

    private static OutboxRecord sampleRecord(String aggregateType, String eventType) {
        return new OutboxRecord(UUID.randomUUID(), aggregateType, UUID.randomUUID(), eventType, "{}", Instant.now());
    }

    @Configuration
    static class BaseInfraConfig {
        @Bean
        JdbcTemplate jdbcTemplate() {
            JdbcTemplate jdbc = mock(JdbcTemplate.class);
            when(jdbc.queryForObject("SELECT COUNT(*) FROM outbox_event WHERE published_at IS NULL", Long.class))
                    .thenReturn(3L);
            return jdbc;
        }

        @Bean
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> kafkaTemplate() {
            return mock(KafkaTemplate.class);
        }

        @Bean
        PlatformTransactionManager transactionManager() {
            return mock(PlatformTransactionManager.class);
        }

        @Bean
        MeterRegistry meterRegistry() {
            return new SimpleMeterRegistry();
        }
    }

    @Configuration
    static class CustomResolverConfig {
        @Bean
        OutboxTopicResolver customTopicResolver() {
            return record -> "custom.topic";
        }
    }
}
