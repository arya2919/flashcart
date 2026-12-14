package com.flashcart.outbox;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.TraceContext;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Headers;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

/**
 * Bridges W3C Trace Context ({@code traceparent} / {@code tracestate}) durably across the
 * transactional outbox asynchronous boundary:
 * <ol>
 *   <li>On outbox write, captures the active span's W3C headers to persist in {@code outbox_event}.</li>
 *   <li>On outbox relay, extracts the persisted W3C parent context, opens a child {@code PRODUCER}
 *       span, and injects the child span's W3C headers into the Kafka {@link ProducerRecord}.</li>
 * </ol>
 */
public class OutboxTraceContext {

    public static final String HEADER_TRACEPARENT = "traceparent";
    public static final String HEADER_TRACESTATE = "tracestate";

    private final Tracer tracer;
    private final Propagator propagator;

    public OutboxTraceContext(Tracer tracer, Propagator propagator) {
        this.tracer = tracer;
        this.propagator = propagator;
    }

    public static OutboxTraceContext noop() {
        return new OutboxTraceContext(null, null);
    }

    public record TraceHeaders(String traceparent, String tracestate) {
        public static final TraceHeaders EMPTY = new TraceHeaders(null, null);
    }

    public TraceHeaders captureCurrent() {
        if (tracer == null || propagator == null) {
            return TraceHeaders.EMPTY;
        }
        TraceContext current = tracer.currentTraceContext() != null
                ? tracer.currentTraceContext().context()
                : null;
        if (current == null) {
            return TraceHeaders.EMPTY;
        }
        Map<String, String> carrier = new HashMap<>(4);
        propagator.inject(current, carrier, Map::put);
        String traceparent = blankToNull(carrier.get(HEADER_TRACEPARENT));
        String tracestate = blankToNull(carrier.get(HEADER_TRACESTATE));
        return new TraceHeaders(traceparent, tracestate);
    }

    public RelaySpanScope startRelayProducerSpan(OutboxRecord event, ProducerRecord<String, String> record) {
        if (tracer == null || propagator == null) {
            injectRawHeaders(record.headers(), event.traceparent(), event.tracestate());
            return RelaySpanScope.NOOP;
        }

        Span.Builder builder;
        if (event.traceparent() != null && !event.traceparent().isBlank()) {
            Map<String, String> carrier = new HashMap<>(4);
            carrier.put(HEADER_TRACEPARENT, event.traceparent());
            if (event.tracestate() != null && !event.tracestate().isBlank()) {
                carrier.put(HEADER_TRACESTATE, event.tracestate());
            }
            builder = propagator.extract(carrier, Map::get);
        } else {
            builder = tracer.spanBuilder();
        }

        Span span = builder
                .name("outbox.publish " + event.eventType())
                .kind(Span.Kind.PRODUCER)
                .tag("flashcart.aggregate_type", event.aggregateType())
                .tag("flashcart.aggregate_id", event.aggregateId().toString())
                .tag("flashcart.event_type", event.eventType())
                .tag("messaging.destination.name", record.topic())
                .start();

        Tracer.SpanInScope inScope = tracer.withSpan(span);
        Map<String, String> outgoing = new HashMap<>(4);
        propagator.inject(span.context(), outgoing, Map::put);
        injectRawHeaders(record.headers(), outgoing.get(HEADER_TRACEPARENT), outgoing.get(HEADER_TRACESTATE));
        return new ActiveRelaySpanScope(span, inScope);
    }

    private static void injectRawHeaders(Headers headers, String traceparent, String tracestate) {
        if (traceparent != null && !traceparent.isBlank()) {
            headers.remove(HEADER_TRACEPARENT);
            headers.add(HEADER_TRACEPARENT, traceparent.getBytes(StandardCharsets.UTF_8));
        }
        if (tracestate != null && !tracestate.isBlank()) {
            headers.remove(HEADER_TRACESTATE);
            headers.add(HEADER_TRACESTATE, tracestate.getBytes(StandardCharsets.UTF_8));
        }
    }

    private static String blankToNull(String value) {
        return (value == null || value.isBlank()) ? null : value;
    }

    public interface RelaySpanScope extends AutoCloseable {
        RelaySpanScope NOOP = new RelaySpanScope() {
            @Override
            public void recordError(Throwable error) {
            }

            @Override
            public void close() {
            }
        };

        void recordError(Throwable error);

        @Override
        void close();
    }

    private static final class ActiveRelaySpanScope implements RelaySpanScope {
        private final Span span;
        private final Tracer.SpanInScope inScope;

        private ActiveRelaySpanScope(Span span, Tracer.SpanInScope inScope) {
            this.span = span;
            this.inScope = inScope;
        }

        @Override
        public void recordError(Throwable error) {
            if (error != null) {
                span.error(error);
            }
        }

        @Override
        public void close() {
            try {
                inScope.close();
            } finally {
                span.end();
            }
        }
    }
}
