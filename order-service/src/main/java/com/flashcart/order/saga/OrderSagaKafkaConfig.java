package com.flashcart.order.saga;

import com.flashcart.common.event.saga.SagaContract;
import com.flashcart.messaging.MessagingKafkaFactoryBuilder;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
@ConditionalOnProperty(name = "flashcart.order.saga.enabled", havingValue = "true", matchIfMissing = true)
public class OrderSagaKafkaConfig {

    public static final String TOPIC_ORDER_SAGA_REPLIES_DLT = "order.saga.replies.v1.DLT";

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> orderSagaListenerFactory(
            MessagingKafkaFactoryBuilder factoryBuilder
    ) {
        return factoryBuilder.forListener(OrderSagaReplyConsumer.LISTENER_ID)
                .dltTopic(TOPIC_ORDER_SAGA_REPLIES_DLT)
                .pinDltPartition(true)
                .buildContainerFactory();
    }

    @Bean
    @ConditionalOnProperty(name = "flashcart.outbox.topic.auto-create", havingValue = "true", matchIfMissing = true)
    public NewTopic orderEventsTopic() {
        return TopicBuilder.name("order.events.v1").partitions(3).replicas(1).build();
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
    public NewTopic paymentCommandsTopic() {
        return TopicBuilder.name(SagaContract.TOPIC_PAYMENT_COMMANDS_V1).partitions(3).replicas(1).build();
    }

    @Bean
    @ConditionalOnProperty(name = "flashcart.outbox.topic.auto-create", havingValue = "true", matchIfMissing = true)
    public NewTopic paymentEventsTopic() {
        return TopicBuilder.name(SagaContract.TOPIC_PAYMENT_EVENTS_V1).partitions(3).replicas(1).build();
    }

    @Bean
    @ConditionalOnProperty(name = "flashcart.outbox.topic.auto-create", havingValue = "true", matchIfMissing = true)
    public NewTopic orderSagaRepliesDltTopic() {
        return TopicBuilder.name(TOPIC_ORDER_SAGA_REPLIES_DLT).partitions(3).replicas(1).build();
    }
}
