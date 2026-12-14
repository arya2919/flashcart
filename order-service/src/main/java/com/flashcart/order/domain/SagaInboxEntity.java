package com.flashcart.order.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "saga_inbox")
public class SagaInboxEntity {

    @Id
    @Column(name = "message_id", nullable = false, updatable = false)
    private UUID messageId;

    @Column(name = "order_id", nullable = false)
    private UUID orderId;

    @Column(name = "message_type", nullable = false, length = 64)
    private String messageType;

    @Column(name = "correlation_id", nullable = false)
    private UUID correlationId;

    @Column(name = "processed_at", nullable = false)
    private Instant processedAt;

    protected SagaInboxEntity() {
    }
}
