package com.flashcart.inventory.saga;

import com.flashcart.common.event.saga.SagaContract;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "flashcart.inventory.saga.enabled", havingValue = "true", matchIfMissing = true)
public class InventoryCommandConsumer {

    public static final String LISTENER_ID = "inventorySagaCommands";

    private final InventorySagaCommandHandler handler;

    public InventoryCommandConsumer(InventorySagaCommandHandler handler) {
        this.handler = handler;
    }

    @KafkaListener(
            id = LISTENER_ID,
            idIsGroup = false,
            groupId = "${spring.kafka.consumer.group-id:inventory-saga-consumer}",
            topics = SagaContract.TOPIC_INVENTORY_COMMANDS_V1,
            containerFactory = "inventorySagaListenerFactory"
    )
    public void onCommand(ConsumerRecord<String, String> record) {
        handler.handleRawCommand(record.value());
    }
}
