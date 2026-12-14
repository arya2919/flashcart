package com.flashcart.search.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class ProductEventKafkaListener {

    public static final String LISTENER_ID = "catalogProductIndexer";

    private final ProductEventProcessor processor;

    public ProductEventKafkaListener(ProductEventProcessor processor) {
        this.processor = processor;
    }

    @KafkaListener(
            id = LISTENER_ID,
            topics = "${flashcart.search.kafka.topic:catalog.product.v1}",
            groupId = "${spring.kafka.consumer.group-id:search-service-indexer-v1}",
            containerFactory = "productEventKafkaListenerContainerFactory"
    )
    public void onProductEvent(ConsumerRecord<String, String> record) {
        processor.process(record);
    }
}
