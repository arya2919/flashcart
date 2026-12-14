package com.flashcart.outbox;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.otel.bridge.OtelCurrentTraceContext;
import io.micrometer.tracing.otel.bridge.OtelPropagator;
import io.micrometer.tracing.otel.bridge.OtelTracer;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.propagation.ContextPropagators;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import io.opentelemetry.sdk.trace.export.SpanExporter;
import io.opentelemetry.sdk.common.CompletableResultCode;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OutboxTracePropagationTest {

    @Test
    void capturesW3cTraceContextOnWriteAndPropagatesChildProducerSpanToKafkaOnAsyncRelay() {
        List<SpanData> exportedSpans = new ArrayList<>();
        SpanExporter inMemoryExporter = new SpanExporter() {
            @Override
            public CompletableResultCode export(Collection<SpanData> spans) {
                exportedSpans.addAll(spans);
                return CompletableResultCode.ofSuccess();
            }

            @Override
            public CompletableResultCode flush() {
                return CompletableResultCode.ofSuccess();
            }

            @Override
            public CompletableResultCode shutdown() {
                return CompletableResultCode.ofSuccess();
            }
        };

        SdkTracerProvider tracerProvider = SdkTracerProvider.builder()
                .addSpanProcessor(SimpleSpanProcessor.create(inMemoryExporter))
                .build();
        ContextPropagators propagators = ContextPropagators.create(W3CTraceContextPropagator.getInstance());
        OpenTelemetrySdk sdk = OpenTelemetrySdk.builder()
                .setTracerProvider(tracerProvider)
                .setPropagators(propagators)
                .build();

        io.opentelemetry.api.trace.Tracer otelApiTracer = sdk.getTracer("test");
        OtelCurrentTraceContext currentTraceContext = new OtelCurrentTraceContext();
        OtelTracer tracer = new OtelTracer(otelApiTracer, currentTraceContext, event -> { });
        OtelPropagator propagator = new OtelPropagator(propagators, otelApiTracer);
        OutboxTraceContext outboxTraceContext = new OutboxTraceContext(tracer, propagator);

        // 1. Capture W3C traceparent during originating HTTP/Saga transaction span
        String originTraceId;
        String originSpanId;
        OutboxTraceContext.TraceHeaders captured;
        Span originSpan = tracer.nextSpan().name("POST /orders").start();
        try (Tracer.SpanInScope ignored = tracer.withSpan(originSpan)) {
            originTraceId = originSpan.context().traceId();
            originSpanId = originSpan.context().spanId();
            captured = outboxTraceContext.captureCurrent();
        } finally {
            originSpan.end();
        }

        assertThat(captured.traceparent()).isNotNull();
        assertThat(captured.traceparent()).contains(originTraceId).contains(originSpanId);

        // 2. Simulate asynchronous relay on a clean thread with NO active span
        assertThat(tracer.currentSpan()).isNull();
        UUID eventId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        OutboxRecord record = new OutboxRecord(
                eventId,
                "Order",
                orderId,
                "ReserveInventory",
                "{\"orderId\":\"" + orderId + "\"}",
                Instant.now(),
                captured.traceparent(),
                captured.tracestate()
        );

        OutboxStore store = new OutboxStore() {
            @Override
            public List<OutboxRecord> claimUnpublishedBatch(int batchSize) {
                return List.of(record);
            }

            @Override
            public void markPublished(UUID id, Instant publishedAt) {
            }

            @Override
            public long countPending() {
                return 0;
            }

            @Override
            public Optional<Instant> findOldestPendingCreatedAt() {
                return Optional.empty();
            }
        };

        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
        @SuppressWarnings("unchecked")
        SendResult<String, String> sendResult = mock(SendResult.class);
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(sendResult));

        OutboxRelayProperties props = new OutboxRelayProperties(
                new OutboxRelayProperties.Relay(true, 1000, 1000, 50, 5000, 30),
                new OutboxRelayProperties.Topic("order.events.v1", 3, 1, false),
                Map.of("ReserveInventory", "inventory.commands.v1"),
                "order-service",
                1,
                new OutboxRelayProperties.Metrics("order.outbox")
        );

        OutboxRelayProcessor processor = new OutboxRelayProcessor(
                store,
                kafkaTemplate,
                null,
                props,
                OutboxTopicResolver.fromProperties(props),
                OutboxHeaderCustomizer.standard("order-service", 1),
                type -> { },
                type -> { },
                outboxTraceContext
        );

        int published = processor.publishNextBatch();
        assertThat(published).isEqualTo(1);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<ProducerRecord<String, String>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafkaTemplate).send(captor.capture());

        ProducerRecord<String, String> sent = captor.getValue();
        Header traceparentHeader = sent.headers().lastHeader(OutboxTraceContext.HEADER_TRACEPARENT);
        assertThat(traceparentHeader).isNotNull();
        String kafkaTraceparent = new String(traceparentHeader.value(), StandardCharsets.UTF_8);
        assertThat(kafkaTraceparent).startsWith("00-" + originTraceId + "-");
        assertThat(kafkaTraceparent).doesNotContain(originSpanId); // Child producer span has new spanId

        SpanData relaySpan = exportedSpans.stream()
                .filter(s -> s.getName().equals("outbox.publish ReserveInventory"))
                .findFirst()
                .orElseThrow();
        assertThat(relaySpan.getTraceId()).isEqualTo(originTraceId);
        assertThat(relaySpan.getParentSpanId()).isEqualTo(originSpanId);
        assertThat(relaySpan.getKind()).isEqualTo(io.opentelemetry.api.trace.SpanKind.PRODUCER);
    }
}
