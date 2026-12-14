package com.flashcart.order.dlt;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.common.event.saga.SagaContract;
import com.flashcart.order.api.error.OrderException;
import com.flashcart.order.dlt.DltReplayDtos.DltReplayJobResponse;
import com.flashcart.order.dlt.DltReplayDtos.DltReplayRequest;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class DltReplayServiceUnitTest {

    private final Clock fixedClock = Clock.fixed(Instant.parse("2026-12-11T12:00:00Z"), ZoneOffset.UTC);

    @Test
    void stripsDiagnosticHeadersPreservesCorrelationAndIncrementsReplayCountWithoutAccumulation() {
        ConsumerRecord<String, String> source = new ConsumerRecord<>(
                SagaContract.TOPIC_INVENTORY_COMMANDS_DLT, 1, 7L, "order-123", "{\"messageId\":\"m-1\"}"
        );
        source.headers().add(new RecordHeader("eventId", "m-1".getBytes(StandardCharsets.UTF_8)));
        source.headers().add(new RecordHeader("correlationId", "corr-1".getBytes(StandardCharsets.UTF_8)));
        source.headers().add(new RecordHeader("dlt-exception-message", "huge stack trace".getBytes(StandardCharsets.UTF_8)));
        source.headers().add(new RecordHeader("kafka_dlt-exception-fqcn", "java.lang.RuntimeException".getBytes(StandardCharsets.UTF_8)));
        source.headers().add(new RecordHeader("replay-count", "2".getBytes(StandardCharsets.UTF_8)));
        source.headers().add(new RecordHeader("replay-job-id", "old-job".getBytes(StandardCharsets.UTF_8)));

        UUID jobId = UUID.randomUUID();
        ProducerRecord<String, String> replayed = DltReplayService.buildReplayRecord(
                source,
                SagaContract.TOPIC_INVENTORY_COMMANDS_V1,
                jobId,
                SagaContract.TOPIC_INVENTORY_COMMANDS_DLT,
                "ops-user",
                3,
                Instant.now(fixedClock)
        );

        assertThat(replayed.topic()).isEqualTo(SagaContract.TOPIC_INVENTORY_COMMANDS_V1);
        assertThat(replayed.key()).isEqualTo("order-123");
        assertThat(replayed.value()).isEqualTo("{\"messageId\":\"m-1\"}");
        assertThat(headerValue(replayed, "eventId")).isEqualTo("m-1");
        assertThat(headerValue(replayed, "correlationId")).isEqualTo("corr-1");
        assertThat(headerValue(replayed, "replay-count")).isEqualTo("3");
        assertThat(headerValue(replayed, "replay-job-id")).isEqualTo(jobId.toString());
        assertThat(headerValue(replayed, "replay-actor")).isEqualTo("ops-user");
        assertThat(replayed.headers().headers("replay-count")).hasSize(1);
        assertThat(replayed.headers().lastHeader("dlt-exception-message")).isNull();
        assertThat(replayed.headers().lastHeader("kafka_dlt-exception-fqcn")).isNull();
    }

    @Test
    void handlesPartialPublicationFailureMalformedAndMaxReplaysCleanly() {
        DltRecordReader reader = mock(DltRecordReader.class);
        DltReplayAuditRepository repo = mock(DltReplayAuditRepository.class);
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);

        when(repo.tryCreateJob(any(), anyString(), anyString(), any(), anyBoolean(), anyString(), any(), any(), any(), anyInt(), anyInt(), any()))
                .thenReturn(true);

        ConsumerRecord<String, String> okRecord = new ConsumerRecord<>(
                SagaContract.TOPIC_INVENTORY_COMMANDS_DLT, 0, 1L, "k1", "{\"messageId\":\"11111111-1111-1111-1111-111111111111\"}"
        );
        ConsumerRecord<String, String> failRecord = new ConsumerRecord<>(
                SagaContract.TOPIC_INVENTORY_COMMANDS_DLT, 0, 2L, "k2", "{\"messageId\":\"22222222-2222-2222-2222-222222222222\"}"
        );
        ConsumerRecord<String, String> malformedRecord = new ConsumerRecord<>(
                SagaContract.TOPIC_INVENTORY_COMMANDS_DLT, 0, 3L, "k3", "{not-json"
        );
        ConsumerRecord<String, String> maxReplayedRecord = new ConsumerRecord<>(
                SagaContract.TOPIC_INVENTORY_COMMANDS_DLT, 0, 4L, "k4", "{\"messageId\":\"44444444-4444-4444-4444-444444444444\"}"
        );
        maxReplayedRecord.headers().add(new RecordHeader("replay-count", "5".getBytes(StandardCharsets.UTF_8)));

        when(reader.readBounded(anyString(), any(), any(), any(), anyInt(), anyLong()))
                .thenReturn(List.of(okRecord, failRecord, malformedRecord, maxReplayedRecord));

        @SuppressWarnings("unchecked")
        SendResult<String, String> sendResult = mock(SendResult.class);
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(sendResult))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("broker timeout")));

        DltReplayService service = new DltReplayService(
                reader,
                repo,
                kafkaTemplate,
                DltReplayProperties.defaults("secret"),
                new DltReplayMetrics(new SimpleMeterRegistry()),
                new ObjectMapper(),
                fixedClock
        );

        DltReplayJobResponse result = service.replay(
                new DltReplayRequest(SagaContract.TOPIC_INVENTORY_COMMANDS_DLT, 0, 0L, 10L, 10, false, 100, "recover"),
                "ops-alice"
        );

        assertThat(result.status()).isEqualTo("PARTIAL_FAILURE");
        assertThat(result.selectedCount()).isEqualTo(4);
        assertThat(result.replayedCount()).isEqualTo(1);
        assertThat(result.failedCount()).isEqualTo(1);
        assertThat(result.skippedCount()).isEqualTo(2);
        assertThat(result.items()).extracting(DltReplayDtos.DltReplayItemResponse::outcome)
                .containsExactly("PUBLISHED", "FAILED", "SKIPPED_MALFORMED", "SKIPPED_MAX_REPLAYS");
    }

    @Test
    void rejectsConcurrentReplayJobOnSameDltWithConflict() {
        DltRecordReader reader = mock(DltRecordReader.class);
        DltReplayAuditRepository repo = mock(DltReplayAuditRepository.class);
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
        when(repo.tryCreateJob(any(), anyString(), anyString(), any(), anyBoolean(), anyString(), any(), any(), any(), anyInt(), anyInt(), any()))
                .thenReturn(false);

        DltReplayService service = new DltReplayService(
                reader,
                repo,
                kafkaTemplate,
                DltReplayProperties.defaults("secret"),
                new DltReplayMetrics(new SimpleMeterRegistry()),
                new ObjectMapper(),
                fixedClock
        );

        assertThatThrownBy(() -> service.replay(
                new DltReplayRequest(SagaContract.TOPIC_PAYMENT_COMMANDS_DLT, null, null, null, 10, false, 50, "test"),
                "ops-bob"
        ))
                .isInstanceOf(OrderException.class)
                .extracting(ex -> ((OrderException) ex).getStatus())
                .isEqualTo(HttpStatus.CONFLICT);
    }

    private static String headerValue(ProducerRecord<String, String> record, String name) {
        var header = record.headers().lastHeader(name);
        return header != null ? new String(header.value(), StandardCharsets.UTF_8) : null;
    }
}
