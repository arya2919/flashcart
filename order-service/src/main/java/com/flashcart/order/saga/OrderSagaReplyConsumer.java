package com.flashcart.order.saga;

import com.flashcart.common.event.saga.SagaContract;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "flashcart.order.saga.enabled", havingValue = "true", matchIfMissing = true)
public class OrderSagaReplyConsumer {

    public static final String LISTENER_ID = "orderSagaReplies";

    private final SagaOrchestrator orchestrator;

    public OrderSagaReplyConsumer(SagaOrchestrator orchestrator) {
        this.orchestrator = orchestrator;
    }

    @KafkaListener(
            id = LISTENER_ID,
            idIsGroup = false,
            groupId = "${spring.kafka.consumer.group-id:order-saga-orchestrator}",
            topics = {SagaContract.TOPIC_INVENTORY_EVENTS_V1, SagaContract.TOPIC_PAYMENT_EVENTS_V1},
            containerFactory = "orderSagaListenerFactory"
    )
    public void onReply(ConsumerRecord<String, String> record) {
        orchestrator.handleRawReply(record.value());
    }
}
