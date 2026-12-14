package com.flashcart.messaging;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.concurrent.TimeUnit;

public class SynchronousDltPublisher {

    private static final Logger log = LoggerFactory.getLogger(SynchronousDltPublisher.class);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final MessagingMetrics metrics;

    public SynchronousDltPublisher(
            KafkaTemplate<String, String> kafkaTemplate,
            MessagingMetrics metrics
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.metrics = metrics;
    }

    public void publish(
            ConsumerRecord<?, ?> sourceRecord,
            String dltTopic,
            boolean pinPartition,
            long sendTimeoutMs,
            Throwable cause
    ) {
        if (dltTopic == null || dltTopic.isBlank()) {
            throw new DltPublicationException(
                    "DLT topic is not configured for source topic=" + sourceRecord.topic(),
                    cause
            );
        }

        String key = sourceRecord.key() != null ? sourceRecord.key().toString() : null;
        String value = sourceRecord.value() != null ? sourceRecord.value().toString() : null;
        ProducerRecord<String, String> dltRecord = pinPartition
                ? new ProducerRecord<>(dltTopic, sourceRecord.partition(), key, value)
                : new ProducerRecord<>(dltTopic, key, value);

        for (Header header : sourceRecord.headers()) {
            dltRecord.headers().add(header);
        }
        addUtf8Header(dltRecord, "dlt-original-topic", sourceRecord.topic());
        addUtf8Header(dltRecord, "dlt-original-partition", String.valueOf(sourceRecord.partition()));
        addUtf8Header(dltRecord, "dlt-original-offset", String.valueOf(sourceRecord.offset()));
        addUtf8Header(dltRecord, "dlt-exception-class", cause != null ? cause.getClass().getName() : "unknown");
        addUtf8Header(dltRecord, "dlt-exception-message", cause != null && cause.getMessage() != null ? cause.getMessage() : "");
        addUtf8Header(dltRecord, "dlt-failed-at", Instant.now().toString());

        try {
            kafkaTemplate.send(dltRecord).get(sendTimeoutMs, TimeUnit.MILLISECONDS);
            metrics.recordDltPublished(sourceRecord.topic(), dltTopic);
            metrics.recordProcessed(sourceRecord.topic(), "dlt", -1L);
            log.warn(
                    "Published poison message to DLT topic={} originalTopic={} partition={} offset={} reason={}",
                    dltTopic,
                    sourceRecord.topic(),
                    sourceRecord.partition(),
                    sourceRecord.offset(),
                    cause != null ? cause.getMessage() : "unknown"
            );
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new DltPublicationException(
                    "Interrupted while publishing poison message to DLT; source offset will NOT be committed",
                    ex
            );
        } catch (Exception ex) {
            log.error(
                    "Failed to publish poison message to DLT topic={} originalTopic={} partition={} offset={}; source offset will NOT be committed",
                    dltTopic,
                    sourceRecord.topic(),
                    sourceRecord.partition(),
                    sourceRecord.offset(),
                    ex
            );
            throw new DltPublicationException(
                    "DLT publication failed; source offset will NOT be committed",
                    ex
            );
        }
    }

    private static void addUtf8Header(ProducerRecord<String, String> record, String key, String value) {
        record.headers().add(new RecordHeader(key, value.getBytes(StandardCharsets.UTF_8)));
    }
}
