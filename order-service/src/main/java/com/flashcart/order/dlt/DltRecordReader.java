package com.flashcart.order.dlt;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Stateless, group-less Kafka DLT reader using manual {@code assign()} and {@code seek()}.
 * Never joins a consumer group, never commits offsets, and never modifies DLT retention or records.
 */
@Component
public class DltRecordReader {

    private final ConsumerFactory<String, String> consumerFactory;

    public DltRecordReader(ConsumerFactory<String, String> consumerFactory) {
        this.consumerFactory = consumerFactory;
    }

    public List<ConsumerRecord<String, String>> readBounded(
            String dltTopic,
            Integer partitionFilter,
            Long fromOffset,
            Long toOffset,
            int maxRecords,
            long pollTimeoutMs
    ) {
        Map<String, Object> props = new HashMap<>(consumerFactory.getConfigurationProperties());
        props.remove(ConsumerConfig.GROUP_ID_CONFIG);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, Math.min(Math.max(maxRecords, 1), 500));

        List<ConsumerRecord<String, String>> collected = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            List<PartitionInfo> partitionInfos = consumer.partitionsFor(dltTopic, Duration.ofMillis(pollTimeoutMs));
            if (partitionInfos == null || partitionInfos.isEmpty()) {
                return List.of();
            }

            List<TopicPartition> targetPartitions = partitionInfos.stream()
                    .filter(p -> partitionFilter == null || p.partition() == partitionFilter)
                    .map(p -> new TopicPartition(dltTopic, p.partition()))
                    .sorted(Comparator.comparingInt(TopicPartition::partition))
                    .toList();
            if (targetPartitions.isEmpty()) {
                return List.of();
            }

            Map<TopicPartition, Long> beginningOffsets = consumer.beginningOffsets(targetPartitions, Duration.ofMillis(pollTimeoutMs));
            Map<TopicPartition, Long> endOffsets = consumer.endOffsets(targetPartitions, Duration.ofMillis(pollTimeoutMs));

            for (TopicPartition tp : targetPartitions) {
                if (collected.size() >= maxRecords) {
                    break;
                }
                long begin = beginningOffsets.getOrDefault(tp, 0L);
                long endExclusive = endOffsets.getOrDefault(tp, 0L);
                long start = fromOffset != null ? Math.max(begin, fromOffset) : begin;
                long stopInclusive = toOffset != null ? Math.min(endExclusive - 1L, toOffset) : endExclusive - 1L;
                if (start > stopInclusive || endExclusive <= 0L) {
                    continue;
                }

                consumer.assign(List.of(tp));
                consumer.seek(tp, start);

                int emptyPolls = 0;
                while (collected.size() < maxRecords && emptyPolls < 3) {
                    ConsumerRecords<String, String> polled = consumer.poll(Duration.ofMillis(Math.min(pollTimeoutMs, 500L)));
                    if (polled.isEmpty()) {
                        emptyPolls++;
                        if (consumer.position(tp) > stopInclusive) {
                            break;
                        }
                        continue;
                    }
                    emptyPolls = 0;
                    boolean passedEnd = false;
                    for (ConsumerRecord<String, String> record : polled.records(tp)) {
                        if (record.offset() < start) {
                            continue;
                        }
                        if (record.offset() > stopInclusive) {
                            passedEnd = true;
                            break;
                        }
                        collected.add(record);
                        if (collected.size() >= maxRecords) {
                            break;
                        }
                    }
                    if (passedEnd || consumer.position(tp) > stopInclusive) {
                        break;
                    }
                }
            }
        }
        return collected;
    }
}
