package com.flashcart.outbox;

@FunctionalInterface
public interface OutboxTopicResolver {

    String resolveTopic(OutboxRecord record);

    static OutboxTopicResolver fromProperties(OutboxRelayProperties properties) {
        return record -> {
            String byEventType = properties.topics().get(record.eventType());
            if (byEventType != null && !byEventType.isBlank()) {
                return byEventType;
            }
            String byAggregateType = properties.topics().get(record.aggregateType());
            if (byAggregateType != null && !byAggregateType.isBlank()) {
                return byAggregateType;
            }
            String defaultTopic = properties.topic().name();
            if (defaultTopic == null || defaultTopic.isBlank()) {
                throw new IllegalStateException(
                        "No Kafka topic configured for outbox eventType=" + record.eventType()
                                + ", aggregateType=" + record.aggregateType()
                );
            }
            return defaultTopic;
        };
    }
}
