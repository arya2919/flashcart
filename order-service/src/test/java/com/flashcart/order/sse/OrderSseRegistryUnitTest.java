package com.flashcart.order.sse;

import com.flashcart.order.api.error.OrderException;
import com.flashcart.order.metrics.OrderMetrics;
import com.flashcart.order.sse.OrderSseRegistry.SseSubscription;
import com.flashcart.order.tracking.PublicOrderStatus;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OrderSseRegistryUnitTest {

    @Test
    void enforcesPerUserOrderPerUserAndGlobalConnectionLimits() {
        OrderSseProperties props = new OrderSseProperties(300_000L, 15_000L, 2, 3, 4, 32);
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        ExecutorService directExecutor = directExecutor();
        OrderSseRegistry registry = new OrderSseRegistry(props, new OrderMetrics(meterRegistry), RecordingEmitter::new, directExecutor);

        UUID orderA = UUID.randomUUID();
        UUID orderB = UUID.randomUUID();
        UUID orderC = UUID.randomUUID();

        // Per-(user, order) limit = 2
        SseSubscription s1 = registry.register("user-1", orderA, 0L);
        SseSubscription s2 = registry.register("user-1", orderA, 0L);
        assertThatThrownBy(() -> registry.register("user-1", orderA, 0L))
                .isInstanceOf(OrderException.class)
                .satisfies(ex -> {
                    OrderException oe = (OrderException) ex;
                    assertThat(oe.getStatus()).isEqualTo(HttpStatus.TOO_MANY_REQUESTS);
                    assertThat(oe.getErrorCode()).isEqualTo("TOO_MANY_CONNECTIONS");
                });

        // Per-user limit = 3
        SseSubscription s3 = registry.register("user-1", orderB, 0L);
        assertThatThrownBy(() -> registry.register("user-1", orderC, 0L))
                .isInstanceOf(OrderException.class)
                .satisfies(ex -> {
                    OrderException oe = (OrderException) ex;
                    assertThat(oe.getStatus()).isEqualTo(HttpStatus.TOO_MANY_REQUESTS);
                });

        // Global limit = 4
        SseSubscription s4 = registry.register("user-2", orderA, 0L);
        assertThat(registry.getActiveConnectionCount()).isEqualTo(4);
        assertThatThrownBy(() -> registry.register("user-2", orderB, 0L))
                .isInstanceOf(OrderException.class)
                .satisfies(ex -> {
                    OrderException oe = (OrderException) ex;
                    assertThat(oe.getStatus()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
                    assertThat(oe.getErrorCode()).isEqualTo("SSE_CAPACITY_EXCEEDED");
                });

        registry.unregister(s1, "closed_completed");
        registry.unregister(s2, "closed_completed");
        registry.unregister(s3, "closed_completed");
        registry.unregister(s4, "closed_completed");
        assertThat(registry.getActiveConnectionCount()).isZero();
        assertThat(registry.getTrackedOrderBucketCount()).isZero();
        assertThat(registry.getTrackedUserBucketCount()).isZero();
        assertThat(registry.getTrackedUserOrderBucketCount()).isZero();
    }

    @Test
    void preventsMissedAndDuplicateEventsAcrossSubscribeBeforeReplayHandoff() {
        OrderSseProperties props = new OrderSseProperties(300_000L, 15_000L, 3, 10, 100, 32);
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        OrderSseRegistry registry = new OrderSseRegistry(props, new OrderMetrics(meterRegistry), RecordingEmitter::new, directExecutor());

        UUID orderId = UUID.randomUUID();
        Instant now = Instant.now();

        // Register BEFORE replay
        SseSubscription sub = registry.register("user-1", orderId, 0L);
        RecordingEmitter emitter = (RecordingEmitter) sub.emitter();

        // Live event seq=2 AND seq=3 arrive WHILE replay is still querying the DB!
        OrderStatusSseEvent evt1 = new OrderStatusSseEvent(orderId, 1L, PublicOrderStatus.Placed, "Placed", now);
        OrderStatusSseEvent evt2 = new OrderStatusSseEvent(orderId, 2L, PublicOrderStatus.Processing, "Processing", now.plusSeconds(1));
        OrderStatusSseEvent evt3 = new OrderStatusSseEvent(orderId, 3L, PublicOrderStatus.Processing, "Processing", now.plusSeconds(2));
        OrderStatusSseEvent evt4 = new OrderStatusSseEvent(orderId, 4L, PublicOrderStatus.Confirmed, "Confirmed", now.plusSeconds(3));

        registry.publishLive(evt2);
        registry.publishLive(evt3);

        // Replay returns seq=1 and seq=2 (overlapping with buffered seq=2!)
        registry.completeReplay(sub, null, List.of(evt1, evt2), false);

        // Then seq=4 arrives live
        registry.publishLive(evt4);

        // Expect: seq=1 (Placed), seq=2 (Processing) — seq=2 NOT duplicated, seq=3 collapsed (same Processing) — seq=4 (Confirmed) + completed!
        assertThat(emitter.sentPayloads).hasSize(3);
        assertThat(emitter.completed.get()).isTrue();
        assertThat(registry.getActiveConnectionCount()).isZero();
    }

    @Test
    void evictsSlowClientWhenBoundedQueueOverflows() {
        OrderSseProperties props = new OrderSseProperties(300_000L, 15_000L, 3, 10, 100, 2);
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        // Queue live events during replay until replayBuffer overflows (cap = 2)
        OrderSseRegistry registry = new OrderSseRegistry(props, new OrderMetrics(meterRegistry), RecordingEmitter::new, directExecutor());

        UUID orderId = UUID.randomUUID();
        Instant now = Instant.now();
        SseSubscription sub = registry.register("user-slow", orderId, 0L);
        RecordingEmitter emitter = (RecordingEmitter) sub.emitter();

        registry.publishLive(new OrderStatusSseEvent(orderId, 1L, PublicOrderStatus.Placed, "Placed", now));
        registry.publishLive(new OrderStatusSseEvent(orderId, 2L, PublicOrderStatus.Processing, "Processing", now));
        // 3rd buffered event exceeds maxQueueSize=2 -> evict slow client
        registry.publishLive(new OrderStatusSseEvent(orderId, 3L, PublicOrderStatus.Confirmed, "Confirmed", now));

        assertThat(sub.isClosed()).isTrue();
        assertThat(emitter.completedWithError.get()).isTrue();
        assertThat(registry.getActiveConnectionCount()).isZero();
        assertThat(meterRegistry.get(OrderMetrics.METRIC_SSE_CONNECTIONS)
                .tag("outcome", "closed_slow_client").counter().count()).isEqualTo(1.0);
    }

    @Test
    void sendsHeartbeatsAndCleansUpOnSendFailure() {
        OrderSseProperties props = new OrderSseProperties(300_000L, 15_000L, 3, 10, 100, 32);
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        AtomicBoolean failSend = new AtomicBoolean(false);
        OrderSseRegistry registry = new OrderSseRegistry(
                props,
                new OrderMetrics(meterRegistry),
                timeout -> new RecordingEmitter(timeout, failSend),
                directExecutor()
        );

        UUID orderId = UUID.randomUUID();
        SseSubscription sub = registry.register("user-hb", orderId, 0L);
        RecordingEmitter emitter = (RecordingEmitter) sub.emitter();
        registry.completeReplay(sub, null, List.of(), false);

        registry.sendHeartbeats();
        assertThat(emitter.sentPayloads).hasSize(1);
        assertThat(meterRegistry.get(OrderMetrics.METRIC_SSE_EVENTS_SENT)
                .tag("kind", "heartbeat").counter().count()).isEqualTo(1.0);

        // Now simulate broken client socket
        failSend.set(true);
        registry.sendHeartbeats();
        assertThat(sub.isClosed()).isTrue();
        assertThat(registry.getActiveConnectionCount()).isZero();
    }

    @Test
    void cleansUpOneThousandEmittersAcrossCompletionTimeoutAndError() throws Exception {
        OrderSseProperties props = new OrderSseProperties(300_000L, 15_000L, 10, 200, 1_500, 32);
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        OrderSseRegistry registry = new OrderSseRegistry(props, new OrderMetrics(meterRegistry), RecordingEmitter::new, pool);

        int total = 1_000;
        List<SseSubscription> subscriptions = new ArrayList<>(total);
        for (int i = 0; i < total; i++) {
            String userId = "user-" + (i % 20);
            UUID orderId = UUID.randomUUID();
            SseSubscription sub = registry.register(userId, orderId, 0L);
            registry.completeReplay(sub, null, List.of(), false);
            subscriptions.add(sub);
        }

        assertThat(registry.getActiveConnectionCount()).isEqualTo(total);
        assertThat(registry.getTrackedOrderBucketCount()).isEqualTo(total);

        CountDownLatch done = new CountDownLatch(total);
        AtomicInteger idx = new AtomicInteger(0);
        for (SseSubscription sub : subscriptions) {
            int n = idx.getAndIncrement();
            pool.execute(() -> {
                try {
                    RecordingEmitter emitter = (RecordingEmitter) sub.emitter();
                    if (n % 3 == 0) {
                        emitter.triggerCompletion();
                    } else if (n % 3 == 1) {
                        emitter.triggerTimeout();
                    } else {
                        emitter.triggerError(new IOException("client disconnected"));
                    }
                    // Repeated callback invocation must be idempotent
                    emitter.triggerCompletion();
                } finally {
                    done.countDown();
                }
            });
        }

        assertThat(done.await(15, TimeUnit.SECONDS)).isTrue();
        assertThat(registry.getActiveConnectionCount()).isZero();
        assertThat(registry.getTrackedOrderBucketCount()).isZero();
        assertThat(registry.getTrackedUserBucketCount()).isZero();
        assertThat(registry.getTrackedUserOrderBucketCount()).isZero();
        pool.shutdownNow();
    }

    private static ExecutorService directExecutor() {
        return new java.util.concurrent.AbstractExecutorService() {
            private volatile boolean shutdown = false;

            @Override
            public void shutdown() {
                shutdown = true;
            }

            @Override
            public List<Runnable> shutdownNow() {
                shutdown = true;
                return List.of();
            }

            @Override
            public boolean isShutdown() {
                return shutdown;
            }

            @Override
            public boolean isTerminated() {
                return shutdown;
            }

            @Override
            public boolean awaitTermination(long timeout, TimeUnit unit) {
                return true;
            }

            @Override
            public void execute(Runnable command) {
                command.run();
            }
        };
    }

    private static final class RecordingEmitter extends SseEmitter {
        final List<Object> sentPayloads = new CopyOnWriteArrayList<>();
        final AtomicBoolean completed = new AtomicBoolean(false);
        final AtomicBoolean completedWithError = new AtomicBoolean(false);
        private final AtomicBoolean failOnSend;
        private Runnable completionCallback;
        private Runnable timeoutCallback;
        private java.util.function.Consumer<Throwable> errorCallback;

        RecordingEmitter(long timeout) {
            this(timeout, new AtomicBoolean(false));
        }

        RecordingEmitter(long timeout, AtomicBoolean failOnSend) {
            super(timeout);
            this.failOnSend = failOnSend;
        }

        @Override
        public void onCompletion(Runnable callback) {
            this.completionCallback = callback;
        }

        @Override
        public void onTimeout(Runnable callback) {
            this.timeoutCallback = callback;
        }

        @Override
        public void onError(java.util.function.Consumer<Throwable> callback) {
            this.errorCallback = callback;
        }

        @Override
        public void send(SseEventBuilder builder) throws IOException {
            if (failOnSend.get()) {
                throw new IOException("Simulated broken pipe");
            }
            sentPayloads.add(builder.build());
        }

        @Override
        public void complete() {
            completed.set(true);
            if (completionCallback != null) {
                completionCallback.run();
            }
        }

        @Override
        public void completeWithError(Throwable ex) {
            completedWithError.set(true);
            if (errorCallback != null) {
                errorCallback.accept(ex);
            }
        }

        void triggerCompletion() {
            if (completionCallback != null) {
                completionCallback.run();
            }
        }

        void triggerTimeout() {
            if (timeoutCallback != null) {
                timeoutCallback.run();
            }
        }

        void triggerError(Throwable ex) {
            if (errorCallback != null) {
                errorCallback.accept(ex);
            }
        }
    }
}
