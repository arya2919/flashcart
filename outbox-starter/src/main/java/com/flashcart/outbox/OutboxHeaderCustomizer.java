package com.flashcart.outbox;

import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeader;

import java.nio.charset.StandardCharsets;

@FunctionalInterface
public interface OutboxHeaderCustomizer {

    void customize(OutboxRecord record, Headers headers);

    static OutboxHeaderCustomizer standard(String source, int schemaVersion) {
        String versionStr = String.valueOf(schemaVersion);
        return (record, headers) -> {
            headers.add(new RecordHeader("eventId", utf8(record.id().toString())));
            headers.add(new RecordHeader("eventType", utf8(record.eventType())));
            headers.add(new RecordHeader("aggregateId", utf8(record.aggregateId().toString())));
            headers.add(new RecordHeader("schemaVersion", utf8(versionStr)));
            headers.add(new RecordHeader("source", utf8(source)));
        };
    }

    private static byte[] utf8(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
