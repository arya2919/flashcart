package com.flashcart.catalog.outbox;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration
public class OutboxKafkaConfig {

    @Bean
    @ConditionalOnProperty(name = "flashcart.outbox.topic.auto-create", havingValue = "true", matchIfMissing = true)
    public NewTopic catalogProductTopic(OutboxProperties properties) {
        return TopicBuilder.name(properties.topic().name())
                .partitions(properties.topic().partitions())
                .replicas(properties.topic().replicas())
                .build();
    }

    @Configuration
    @EnableScheduling
    @ConditionalOnProperty(name = "flashcart.outbox.relay.enabled", havingValue = "true", matchIfMissing = true)
    static class OutboxSchedulingConfig {
    }
}
