package com.flashcart.payment.saga;

import com.flashcart.common.event.saga.SagaContract;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "flashcart.payment.saga.enabled", havingValue = "true", matchIfMissing = true)
public class PaymentCommandConsumer {

    public static final String LISTENER_ID = "paymentSagaCommands";

    private final PaymentSagaCommandHandler handler;

    public PaymentCommandConsumer(PaymentSagaCommandHandler handler) {
        this.handler = handler;
    }

    @KafkaListener(
            id = LISTENER_ID,
            idIsGroup = false,
            groupId = "${spring.kafka.consumer.group-id:payment-saga-consumer}",
            topics = SagaContract.TOPIC_PAYMENT_COMMANDS_V1,
            containerFactory = "paymentSagaListenerFactory"
    )
    public void onCommand(ConsumerRecord<String, String> record) {
        handler.handleRawCommand(record.value());
    }
}
