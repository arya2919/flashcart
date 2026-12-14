package com.flashcart.order.sse;

import com.flashcart.order.api.error.OrderException;
import com.flashcart.order.domain.OrderStatus;
import com.flashcart.order.metrics.OrderMetrics;
import com.flashcart.order.saga.SagaStatus;
import com.flashcart.order.tracking.PublicOrderStatus;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongFunction;

/**
 * Single-instance SSE subscriber registry, connection limiter, heartbeat broadcaster, and
 * post-commit event dispatcher.
 *
 * <p>Limits (per-(user,order), per-user, and global) are enforced in-memory for this service
 * instance. Multi-replica deployments must either apply sticky routing / edge connection limits
 * or use a shared pub/sub + counter store.
 */
@Component
public class OrderSseRegistry implements OrderSsePublisher {

    public static final String EVENT_NAME = "order-status";
    private static final int RETRY_AFTER_SECONDS = 5;

    private static final Logger log = LoggerFactory.getLogger(OrderSseRegistry.class);

    private final OrderSseProperties properties;
    private final OrderMetrics metrics;
    private final LongFunction<SseEmitter> emitterFactory;
    private final ExecutorService dispatchExecutor;

    private final AtomicInteger globalConnections = new AtomicInteger(0);
    private final ConcurrentHashMap<String, AtomicInteger> userConnections = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<UserOrderKey, AtomicInteger> userOrderConnections = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<UUID, Set<SseSubscription>> orderSubscriptions = new ConcurrentHashMap<>();

    @Autowired
    public OrderSseRegistry(OrderSseProperties properties, OrderMetrics metrics) {
        this(properties, metrics, SseEmitter::new, Executors.newVirtualThreadPerTaskExecutor());
    }

    OrderSseRegistry(
            OrderSseProperties properties,
            OrderMetrics metrics,
            LongFunction<SseEmitter> emitterFactory,
            ExecutorService dispatchExecutor
    ) {
        this.properties = properties;
        this.metrics = metrics;
        this.emitterFactory = emitterFactory;
        this.dispatchExecutor = dispatchExecutor;
        this.metrics.registerActiveSseConnectionsGauge(this::getActiveConnectionCount);
    }

    /**
     * Atomically reserves connection limits and registers the subscriber BEFORE historical DB
     * replay starts so no live post-commit event can be lost in the handoff window.
     */
    public SseSubscription register(String userId, UUID orderId, long lastEventId) {
        reserveConnectionLimits(userId, orderId);

        SseEmitter emitter = emitterFactory.apply(properties.timeoutMs());
        SseSubscription subscription = new SseSubscription(
                userId,
                orderId,
                emitter,
                lastEventId,
                properties.maxQueueSize()
        );

        orderSubscriptions.compute(orderId, (key, existing) -> {
            Set<SseSubscription> set = existing != null ? existing : ConcurrentHashMap.newKeySet();
            set.add(subscription);
            return set;
        });

        emitter.onCompletion(() -> unregister(subscription, "closed_completed"));
        emitter.onTimeout(() -> {
            unregister(subscription, "closed_timeout");
            safeComplete(emitter);
        });
        emitter.onError(ex -> unregister(subscription, "closed_error"));

        metrics.recordSseConnection("opened");
        return subscription;
    }

    /**
     * Completes the subscribe-before-replay handoff: queues historical rows ahead of any buffered
     * live events, deduplicates by monotonic eventSeq, collapses consecutive identical public
     * statuses, and triggers serialized async delivery.
     */
    public void completeReplay(
            SseSubscription subscription,
            PublicOrderStatus priorPublicStatus,
            List<OrderStatusSseEvent> historicalEvents,
            boolean alreadyTerminal
    ) {
        if (subscription.isClosed()) {
            return;
        }
        boolean shouldSchedule = subscription.finishReplay(priorPublicStatus, historicalEvents, alreadyTerminal);
        if (shouldSchedule) {
            scheduleDrain(subscription);
        }
    }

    @Override
    public void publishAfterCommit(
            UUID orderId,
            long eventSeq,
            OrderStatus internalStatus,
            SagaStatus sagaStatus,
            Instant timestamp
    ) {
        if (orderId == null || eventSeq <= 0 || internalStatus == null) {
            return;
        }
        PublicOrderStatus publicStatus = PublicOrderStatus.from(internalStatus, sagaStatus);
        String message = PublicOrderStatus.customerMessage(internalStatus, sagaStatus);
        OrderStatusSseEvent event = new OrderStatusSseEvent(orderId, eventSeq, publicStatus, message, timestamp);

        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    publishLive(event);
                }
            });
        } else {
            publishLive(event);
        }
    }

    public void publishLive(OrderStatusSseEvent event) {
        Set<SseSubscription> subscribers = orderSubscriptions.get(event.orderId());
        if (subscribers == null || subscribers.isEmpty()) {
            return;
        }
        for (SseSubscription subscription : List.copyOf(subscribers)) {
            if (subscription.isClosed()) {
                continue;
            }
            EnqueueResult result = subscription.enqueueLive(event);
            if (result == EnqueueResult.OVERFLOW) {
                log.warn("Evicting slow SSE subscriber userId={} orderId={} (queue cap={} exceeded)",
                        subscription.userId(), subscription.orderId(), properties.maxQueueSize());
                unregister(subscription, "closed_slow_client");
                safeCompleteWithError(subscription.emitter(),
                        new IllegalStateException("SSE client too slow; reconnect with Last-Event-ID"));
            } else if (result == EnqueueResult.SCHEDULE) {
                scheduleDrain(subscription);
            }
        }
    }

    @Scheduled(
            fixedDelayString = "${flashcart.order.sse.heartbeat-interval-ms:15000}",
            initialDelayString = "${flashcart.order.sse.heartbeat-interval-ms:15000}"
    )
    public void sendHeartbeats() {
        if (orderSubscriptions.isEmpty()) {
            return;
        }
        List<SseSubscription> snapshot = new ArrayList<>();
        for (Set<SseSubscription> set : orderSubscriptions.values()) {
            snapshot.addAll(set);
        }
        for (SseSubscription subscription : snapshot) {
            if (subscription.isClosed()) {
                continue;
            }
            if (subscription.requestHeartbeat()) {
                scheduleDrain(subscription);
            }
        }
    }

    public void unregister(SseSubscription subscription, String outcome) {
        if (!subscription.markClosed()) {
            return;
        }
        orderSubscriptions.computeIfPresent(subscription.orderId(), (key, set) -> {
            set.remove(subscription);
            return set.isEmpty() ? null : set;
        });

        decrementCounter(userOrderConnections, new UserOrderKey(subscription.userId(), subscription.orderId()));
        decrementCounter(userConnections, subscription.userId());
        globalConnections.updateAndGet(current -> Math.max(0, current - 1));

        metrics.recordSseConnection(outcome);
    }

    public int getActiveConnectionCount() {
        return globalConnections.get();
    }

    int getTrackedOrderBucketCount() {
        return orderSubscriptions.size();
    }

    int getTrackedUserBucketCount() {
        return userConnections.size();
    }

    int getTrackedUserOrderBucketCount() {
        return userOrderConnections.size();
    }

    @PreDestroy
    public void shutdown() {
        List<SseSubscription> all = new ArrayList<>();
        for (Set<SseSubscription> set : orderSubscriptions.values()) {
            all.addAll(set);
        }
        for (SseSubscription subscription : all) {
            unregister(subscription, "closed_completed");
            safeComplete(subscription.emitter());
        }
        dispatchExecutor.shutdownNow();
    }

    private void scheduleDrain(SseSubscription subscription) {
        try {
            dispatchExecutor.execute(() -> drain(subscription));
        } catch (RuntimeException ex) {
            unregister(subscription, "closed_error");
            safeCompleteWithError(subscription.emitter(), ex);
        }
    }

    private void drain(SseSubscription subscription) {
        while (true) {
            DrainAction action = subscription.nextAction();
            if (action == null) {
                return;
            }
            if (action.kind() == ActionKind.COMPLETE) {
                unregister(subscription, "closed_completed");
                safeComplete(subscription.emitter());
                return;
            }
            try {
                if (action.kind() == ActionKind.HEARTBEAT) {
                    subscription.emitter().send(SseEmitter.event().comment("heartbeat"));
                    metrics.recordSseEventSent("heartbeat");
                } else {
                    OrderStatusSseEvent event = action.event();
                    subscription.emitter().send(
                            SseEmitter.event()
                                    .id(Long.toString(event.eventSeq()))
                                    .name(EVENT_NAME)
                                    .data(event, MediaType.APPLICATION_JSON)
                    );
                    metrics.recordSseEventSent(action.kind() == ActionKind.REPLAY ? "replay" : "live");
                }
            } catch (IOException | IllegalStateException ex) {
                log.debug("SSE send failed for userId={} orderId={}: {}",
                        subscription.userId(), subscription.orderId(), ex.getMessage());
                unregister(subscription, "closed_error");
                safeComplete(subscription.emitter());
                return;
            }
        }
    }

    private void reserveConnectionLimits(String userId, UUID orderId) {
        if (!tryIncrementGlobal()) {
            metrics.recordSseConnection("rejected_global_limit");
            throw new OrderException(
                    HttpStatus.SERVICE_UNAVAILABLE,
                    "SSE_CAPACITY_EXCEEDED",
                    "Order event stream capacity exceeded on this instance; retry shortly",
                    Map.of("retryAfterSeconds", RETRY_AFTER_SECONDS)
            );
        }

        if (!tryIncrementMapCounter(userConnections, userId, properties.maxConnectionsPerUser())) {
            globalConnections.updateAndGet(current -> Math.max(0, current - 1));
            metrics.recordSseConnection("rejected_user_limit");
            throw new OrderException(
                    HttpStatus.TOO_MANY_REQUESTS,
                    "TOO_MANY_CONNECTIONS",
                    "Maximum concurrent order event streams per user exceeded",
                    Map.of(
                            "limit", properties.maxConnectionsPerUser(),
                            "scope", "user",
                            "retryAfterSeconds", RETRY_AFTER_SECONDS
                    )
            );
        }

        UserOrderKey userOrderKey = new UserOrderKey(userId, orderId);
        if (!tryIncrementMapCounter(userOrderConnections, userOrderKey, properties.maxConnectionsPerUserOrder())) {
            decrementCounter(userConnections, userId);
            globalConnections.updateAndGet(current -> Math.max(0, current - 1));
            metrics.recordSseConnection("rejected_user_order_limit");
            throw new OrderException(
                    HttpStatus.TOO_MANY_REQUESTS,
                    "TOO_MANY_CONNECTIONS",
                    "Maximum concurrent event streams for this order exceeded",
                    Map.of(
                            "limit", properties.maxConnectionsPerUserOrder(),
                            "scope", "user_order",
                            "retryAfterSeconds", RETRY_AFTER_SECONDS
                    )
            );
        }
    }

    private boolean tryIncrementGlobal() {
        while (true) {
            int current = globalConnections.get();
            if (current >= properties.maxGlobalConnections()) {
                return false;
            }
            if (globalConnections.compareAndSet(current, current + 1)) {
                return true;
            }
        }
    }

    private static <K> boolean tryIncrementMapCounter(
            ConcurrentHashMap<K, AtomicInteger> map,
            K key,
            int maxAllowed
    ) {
        AtomicBoolean reserved = new AtomicBoolean(false);
        map.compute(key, (k, existing) -> {
            if (existing == null) {
                reserved.set(true);
                return new AtomicInteger(1);
            }
            if (existing.get() >= maxAllowed) {
                reserved.set(false);
                return existing;
            }
            existing.incrementAndGet();
            reserved.set(true);
            return existing;
        });
        return reserved.get();
    }

    private static <K> void decrementCounter(ConcurrentHashMap<K, AtomicInteger> map, K key) {
        map.computeIfPresent(key, (k, existing) -> existing.decrementAndGet() <= 0 ? null : existing);
    }

    private static void safeComplete(SseEmitter emitter) {
        try {
            emitter.complete();
        } catch (RuntimeException ignored) {
            // Emitter already completed or disconnected
        }
    }

    private static void safeCompleteWithError(SseEmitter emitter, Throwable error) {
        try {
            emitter.completeWithError(error);
        } catch (RuntimeException ignored) {
            // Emitter already completed or disconnected
        }
    }

    private record UserOrderKey(String userId, UUID orderId) {
    }

    private enum EnqueueResult {
        QUEUED,
        SCHEDULE,
        OVERFLOW,
        IGNORED
    }

    private enum ActionKind {
        REPLAY,
        LIVE,
        HEARTBEAT,
        COMPLETE
    }

    private record DrainAction(ActionKind kind, OrderStatusSseEvent event) {
    }

    public static final class SseSubscription {

        private final String userId;
        private final UUID orderId;
        private final SseEmitter emitter;
        private final int maxQueueSize;
        private final AtomicBoolean closed = new AtomicBoolean(false);

        private final Deque<DrainAction> deliveryQueue = new ArrayDeque<>();
        private final Deque<OrderStatusSseEvent> replayBuffer = new ArrayDeque<>();
        private boolean replayInProgress = true;
        private boolean draining = false;
        private boolean heartbeatPending = false;
        private boolean completeAfterDrain = false;
        private long lastDeliveredSeq;
        private PublicOrderStatus lastEmittedPublicStatus;

        SseSubscription(String userId, UUID orderId, SseEmitter emitter, long lastEventId, int maxQueueSize) {
            this.userId = userId;
            this.orderId = orderId;
            this.emitter = emitter;
            this.lastDeliveredSeq = Math.max(0L, lastEventId);
            this.maxQueueSize = maxQueueSize;
        }

        public String userId() {
            return userId;
        }

        public UUID orderId() {
            return orderId;
        }

        public SseEmitter emitter() {
            return emitter;
        }

        public boolean isClosed() {
            return closed.get();
        }

        synchronized boolean markClosed() {
            if (!closed.compareAndSet(false, true)) {
                return false;
            }
            deliveryQueue.clear();
            replayBuffer.clear();
            heartbeatPending = false;
            completeAfterDrain = false;
            return true;
        }

        synchronized boolean finishReplay(
                PublicOrderStatus priorPublicStatus,
                List<OrderStatusSseEvent> historicalEvents,
                boolean alreadyTerminal
        ) {
            if (closed.get()) {
                return false;
            }
            this.lastEmittedPublicStatus = priorPublicStatus;
            for (OrderStatusSseEvent event : historicalEvents) {
                acceptOrderedEvent(event, ActionKind.REPLAY);
            }
            while (!replayBuffer.isEmpty()) {
                OrderStatusSseEvent buffered = replayBuffer.pollFirst();
                acceptOrderedEvent(buffered, ActionKind.LIVE);
            }
            this.replayInProgress = false;
            if (alreadyTerminal || isTerminal(lastEmittedPublicStatus)) {
                this.completeAfterDrain = true;
            }
            return tryStartDrain();
        }

        synchronized EnqueueResult enqueueLive(OrderStatusSseEvent event) {
            if (closed.get() || completeAfterDrain) {
                return EnqueueResult.IGNORED;
            }
            if (replayInProgress) {
                if (replayBuffer.size() >= maxQueueSize) {
                    return EnqueueResult.OVERFLOW;
                }
                replayBuffer.addLast(event);
                return EnqueueResult.QUEUED;
            }
            if (event.eventSeq() <= lastDeliveredSeq) {
                return EnqueueResult.IGNORED;
            }
            if (deliveryQueue.size() >= maxQueueSize) {
                return EnqueueResult.OVERFLOW;
            }
            acceptOrderedEvent(event, ActionKind.LIVE);
            return tryStartDrain() ? EnqueueResult.SCHEDULE : EnqueueResult.QUEUED;
        }

        synchronized boolean requestHeartbeat() {
            if (closed.get() || replayInProgress || completeAfterDrain) {
                return false;
            }
            heartbeatPending = true;
            return tryStartDrain();
        }

        synchronized DrainAction nextAction() {
            if (closed.get()) {
                draining = false;
                return null;
            }
            if (!deliveryQueue.isEmpty()) {
                return deliveryQueue.pollFirst();
            }
            if (completeAfterDrain) {
                completeAfterDrain = false;
                draining = false;
                return new DrainAction(ActionKind.COMPLETE, null);
            }
            if (heartbeatPending) {
                heartbeatPending = false;
                return new DrainAction(ActionKind.HEARTBEAT, null);
            }
            draining = false;
            return null;
        }

        private void acceptOrderedEvent(OrderStatusSseEvent event, ActionKind kind) {
            if (event.eventSeq() <= lastDeliveredSeq) {
                return;
            }
            lastDeliveredSeq = event.eventSeq();
            if (event.status() != lastEmittedPublicStatus) {
                lastEmittedPublicStatus = event.status();
                deliveryQueue.addLast(new DrainAction(kind, event));
                if (isTerminal(event.status())) {
                    completeAfterDrain = true;
                }
            }
        }

        private boolean tryStartDrain() {
            if (draining) {
                return false;
            }
            if (deliveryQueue.isEmpty() && !heartbeatPending && !completeAfterDrain) {
                return false;
            }
            draining = true;
            return true;
        }

        private static boolean isTerminal(PublicOrderStatus status) {
            return status == PublicOrderStatus.Confirmed || status == PublicOrderStatus.Cancelled;
        }
    }
}
