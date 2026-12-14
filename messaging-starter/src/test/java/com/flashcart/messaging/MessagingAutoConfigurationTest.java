package com.flashcart.messaging;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.MicrometerConsumerListener;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class MessagingAutoConfigurationTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(MessagingAutoConfiguration.class))
            .withBean(MeterRegistry.class, SimpleMeterRegistry::new)
            .withBean(DefaultKafkaProducerFactory.class, () -> new DefaultKafkaProducerFactory<>(new HashMap<>()))
            .withBean(DefaultKafkaConsumerFactory.class, () -> new DefaultKafkaConsumerFactory<>(new HashMap<>()))
            .withBean(KafkaTemplate.class, () -> mock(KafkaTemplate.class));

    @Test
    void autoConfiguresMessagingBeansDefaultBackoffAndSafeProducerDefaults() {
        contextRunner.run(context -> {
            assertThat(context).hasSingleBean(MessagingMetrics.class);
            assertThat(context).hasSingleBean(SynchronousDltPublisher.class);
            assertThat(context).hasSingleBean(ConsumerOutageRecoveryCoordinator.class);
            assertThat(context).hasSingleBean(MessagingKafkaFactoryBuilder.class);

            FlashCartMessagingProperties props = context.getBean(FlashCartMessagingProperties.class);
            assertThat(props.retry().maxRetries()).isEqualTo(3);
            assertThat(props.retry().initialIntervalMs()).isEqualTo(1000L);
            assertThat(props.retry().multiplier()).isEqualTo(2.0);
            assertThat(props.retry().maxIntervalMs()).isEqualTo(4000L);

            DefaultKafkaProducerFactory<?, ?> producerFactory = context.getBean(DefaultKafkaProducerFactory.class);
            Map<String, Object> configs = producerFactory.getConfigurationProperties();
            assertThat(configs.get(ProducerConfig.ACKS_CONFIG)).isEqualTo("all");
            assertThat(configs.get(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG)).isEqualTo(true);
            assertThat(configs.get(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG)).isEqualTo(10000);
            assertThat(configs.get(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION)).isEqualTo(5);

            DefaultKafkaConsumerFactory<?, ?> consumerFactory = context.getBean(DefaultKafkaConsumerFactory.class);
            assertThat(consumerFactory.getListeners())
                    .anyMatch(MicrometerConsumerListener.class::isInstance);
        });
    }

    @Test
    void synchronousDltPublisherThrowsWhenSendFailsSoSourceOffsetStaysUncommitted() {
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> template = mock(KafkaTemplate.class);
        CompletableFuture<org.springframework.kafka.support.SendResult<String, String>> failedFuture =
                CompletableFuture.failedFuture(new RuntimeException("broker unavailable"));
        when(template.send(any(ProducerRecord.class))).thenReturn(failedFuture);

        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        SynchronousDltPublisher publisher = new SynchronousDltPublisher(template, new MessagingMetrics(registry));
        ConsumerRecord<String, String> source = new ConsumerRecord<>("orders.v1", 0, 42L, "key-1", "{bad json");

        assertThatThrownBy(() -> publisher.publish(source, "orders.v1.DLT", true, 500L, new IllegalArgumentException("bad")))
                .isInstanceOf(DltPublicationException.class)
                .hasMessageContaining("source offset will NOT be committed");

        assertThat(registry.find(MessagingMetrics.METRIC_DLT).counter()).isNull();
    }

    @Test
    void transactionalInboxHelperValidatesIdentifierAndReportsClaimResult() {
        JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
        when(jdbcTemplate.update(anyString(), any(), any(), any(), any())).thenReturn(1, 0);

        TransactionalInboxHelper helper = new TransactionalInboxHelper(jdbcTemplate);
        UUID messageId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();

        assertThat(helper.tryClaimMessage("saga_inbox", messageId, orderId, "InventoryReserved", Instant.now())).isTrue();
        assertThat(helper.tryClaimMessage("saga_inbox", messageId, orderId, "InventoryReserved", Instant.now())).isFalse();
        assertThatThrownBy(() -> helper.tryClaimMessage("bad;DROP TABLE", messageId, orderId, "X", Instant.now()))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
