package com.flashcart.payment.saga;

import com.flashcart.common.event.saga.SagaContract;
import com.flashcart.messaging.MessagingKafkaFactoryBuilder;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
@ConditionalOnProperty(name = "flashcart.payment.saga.enabled", havingValue = "true", matchIfMissing = true)
public class PaymentKafkaConsumerConfig {

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> paymentSagaListenerFactory(
            MessagingKafkaFactoryBuilder factoryBuilder
    ) {
        return factoryBuilder.forListener(PaymentCommandConsumer.LISTENER_ID)
                .dltTopic(SagaContract.TOPIC_PAYMENT_COMMANDS_DLT)
                .pinDltPartition(true)
                .buildContainerFactory();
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
    public NewTopic paymentCommandsDltTopic() {
        return TopicBuilder.name(SagaContract.TOPIC_PAYMENT_COMMANDS_DLT).partitions(3).replicas(1).build();
    }
}
