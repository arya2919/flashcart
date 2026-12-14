package com.flashcart.payment.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "payment_command_inbox")
public class PaymentCommandInboxEntity {

    @Id
    @Column(name = "message_id", nullable = false, updatable = false)
    private UUID messageId;

    @Column(name = "order_id", nullable = false)
    private UUID orderId;

    @Column(name = "correlation_id", nullable = false)
    private UUID correlationId;

    @Column(name = "message_type", nullable = false, length = 64)
    private String messageType;

    @Column(name = "operation_key", nullable = false, length = 128)
    private String operationKey;

    @Column(name = "status", nullable = false, length = 32)
    private String status;

    @Column(name = "reply_event_id")
    private UUID replyEventId;

    @Column(name = "reply_event_type", length = 64)
    private String replyEventType;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(name = "reply_payload", columnDefinition = "jsonb")
    private String replyPayload;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    protected PaymentCommandInboxEntity() {
    }
}
