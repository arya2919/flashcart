package com.flashcart.order.sse;

import com.flashcart.order.domain.OrderStatus;
import com.flashcart.order.saga.SagaStatus;

import java.time.Instant;
import java.util.UUID;

/**
 * Publishes public order status transitions to active SSE subscribers strictly after transaction commit.
 */
public interface OrderSsePublisher {

    void publishAfterCommit(
            UUID orderId,
            long eventSeq,
            OrderStatus internalStatus,
            SagaStatus sagaStatus,
            Instant timestamp
    );
}
