package com.flashcart.inventory.saga;

import com.flashcart.common.event.saga.SagaContract;
import com.flashcart.messaging.MessagingKafkaFactoryBuilder;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
@ConditionalOnProperty(name = "flashcart.inventory.saga.enabled", havingValue = "true", matchIfMissing = true)
public class InventoryKafkaConsumerConfig {

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> inventorySagaListenerFactory(
            MessagingKafkaFactoryBuilder factoryBuilder
    ) {
        return factoryBuilder.forListener(InventoryCommandConsumer.LISTENER_ID)
                .dltTopic(SagaContract.TOPIC_INVENTORY_COMMANDS_DLT)
                .pinDltPartition(true)
                .buildContainerFactory();
    }

    @Bean
    @ConditionalOnProperty(name = "flashcart.outbox.topic.auto-create", havingValue = "true", matchIfMissing = true)
    public NewTopic inventoryCommandsTopic() {
        return TopicBuilder.name(SagaContract.TOPIC_INVENTORY_COMMANDS_V1).partitions(3).replicas(1).build();
    }

    @Bean
    @ConditionalOnProperty(name = "flashcart.outbox.topic.auto-create", havingValue = "true", matchIfMissing = true)
    public NewTopic inventoryEventsTopic() {
        return TopicBuilder.name(SagaContract.TOPIC_INVENTORY_EVENTS_V1).partitions(3).replicas(1).build();
    }

    @Bean
    @ConditionalOnProperty(name = "flashcart.outbox.topic.auto-create", havingValue = "true", matchIfMissing = true)
    public NewTopic inventoryCommandsDltTopic() {
        return TopicBuilder.name(SagaContract.TOPIC_INVENTORY_COMMANDS_DLT).partitions(3).replicas(1).build();
    }
}
