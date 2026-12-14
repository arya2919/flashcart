package com.flashcart.payment.saga;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.common.event.saga.SagaContract;
import com.flashcart.common.event.saga.SagaMessage;
import com.flashcart.common.event.saga.SagaPayloads.ChargePaymentCommand;
import com.flashcart.common.event.saga.SagaPayloads.PaymentCapturedReply;
import com.flashcart.common.event.saga.SagaPayloads.PaymentDeclinedReply;
import com.flashcart.common.event.saga.SagaPayloads.PaymentRefundFailedReply;
import com.flashcart.common.event.saga.SagaPayloads.PaymentRefundedReply;
import com.flashcart.common.event.saga.SagaPayloads.RefundPaymentCommand;
import com.flashcart.payment.api.dto.PaymentDtos.PaymentResponse;
import com.flashcart.payment.api.dto.PaymentDtos.RefundResponse;
import com.flashcart.payment.api.error.PaymentException;
import com.flashcart.payment.domain.PaymentStatus;
import com.flashcart.payment.domain.RefundStatus;
import com.flashcart.payment.repository.PaymentJdbcRepository;
import com.flashcart.payment.saga.PaymentSagaInboxRepository.CommandInboxRow;
import com.flashcart.payment.service.PaymentService;
import com.flashcart.payment.service.PaymentService.ChargeCallOutcome;
import com.flashcart.payment.service.PaymentService.RefundCallOutcome;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.time.Instant;
import java.util.UUID;

@Service
public class PaymentSagaCommandHandler {

    private static final Logger log = LoggerFactory.getLogger(PaymentSagaCommandHandler.class);

    private final PaymentService paymentService;
    private final PaymentJdbcRepository paymentRepository;
    private final PaymentSagaInboxRepository inboxRepository;
    private final TransactionTemplate transactionTemplate;
    private final ObjectMapper objectMapper;
    private final Clock clock;

    public PaymentSagaCommandHandler(
            PaymentService paymentService,
            PaymentJdbcRepository paymentRepository,
            PaymentSagaInboxRepository inboxRepository,
            PlatformTransactionManager transactionManager,
            ObjectMapper objectMapper,
            Clock clock
    ) {
        this.paymentService = paymentService;
        this.paymentRepository = paymentRepository;
        this.inboxRepository = inboxRepository;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
        this.objectMapper = objectMapper;
        this.clock = clock;
    }

    public void handleRawCommand(String rawJson) {
        ParsedCommand cmd = parseCommand(rawJson);

        // TxA: Claim durable command inbox entry (or replay if already COMPLETED). Never holds DB locks across gateway!
        ClaimDecision decision = transactionTemplate.execute(tx -> {
            Instant now = Instant.now(clock);
            boolean claimed = inboxRepository.claimInProgress(
                    cmd.messageId(), cmd.orderId(), cmd.correlationId(), cmd.messageType(), cmd.operationKey(), now
            );
            if (claimed) {
                return ClaimDecision.EXECUTE;
            }
            CommandInboxRow existing = inboxRepository.findByMessageId(cmd.messageId())
                    .orElseThrow(() -> new IllegalStateException("Inbox row vanished: " + cmd.messageId()));
            if (PaymentSagaInboxRepository.STATUS_COMPLETED.equals(existing.status())
                    && existing.replyEventId() != null && existing.replyPayload() != null) {
                paymentRepository.insertOutboxEvent(
                        UUID.randomUUID(),
                        "Payment",
                        existing.orderId(),
                        existing.replyEventType(),
                        existing.replyPayload(),
                        now
                );
                log.info("Replayed completed payment reply eventId={} type={} for duplicate command messageId={}",
                        existing.replyEventId(), existing.replyEventType(), cmd.messageId());
                return ClaimDecision.REPLAYED;
            }
            // Unfinished IN_PROGRESS or WAITING_RECONCILIATION command: resume safely (PaymentService is idempotent).
            return ClaimDecision.EXECUTE;
        });

        if (decision == ClaimDecision.REPLAYED) {
            return;
        }

        // Execute business operation OUTSIDE any outer DB transaction (PaymentService handles split Tx1 -> GW -> Tx2).
        switch (cmd.messageType()) {
            case SagaContract.CMD_CHARGE_PAYMENT -> handleCharge(cmd);
            case SagaContract.CMD_REFUND_PAYMENT -> handleRefund(cmd);
            default -> throw new IllegalArgumentException("Unsupported payment command: " + cmd.messageType());
        }
    }

    private void handleCharge(ParsedCommand cmd) {
        ChargePaymentCommand payload = convert(cmd.payloadNode(), ChargePaymentCommand.class);
        try {
            ChargeCallOutcome outcome = paymentService.charge(
                    cmd.orderId(), payload.amountCents(), payload.currency(), cmd.operationKey(), false
            );
            PaymentResponse payment = outcome.response();

            transactionTemplate.executeWithoutResult(tx -> {
                Instant now = Instant.now(clock);
                if (payment.status() == PaymentStatus.CAPTURED) {
                    completeWithReply(
                            cmd,
                            SagaContract.EVT_PAYMENT_CAPTURED,
                            new PaymentCapturedReply(payment.id(), payment.orderId(), payment.amountCents(),
                                    payment.currency(), payment.gatewayRef()),
                            now
                    );
                } else if (payment.status() == PaymentStatus.DECLINED) {
                    completeWithReply(
                            cmd,
                            SagaContract.EVT_PAYMENT_DECLINED,
                            new PaymentDeclinedReply(payment.id(), payment.orderId(), payment.failureReason()),
                            now
                    );
                } else {
                    // UNKNOWN or in-flight INITIATED: wait for PaymentReconciliationService (NEVER emit premature DECLINED!).
                    inboxRepository.markWaitingReconciliation(cmd.messageId(), now);
                }
            });
        } catch (PaymentException ex) {
            transactionTemplate.executeWithoutResult(tx -> {
                Instant now = Instant.now(clock);
                completeWithReply(
                        cmd,
                        SagaContract.EVT_PAYMENT_DECLINED,
                        new PaymentDeclinedReply(null, cmd.orderId(), ex.getErrorCode() + ": " + ex.getMessage()),
                        now
                );
            });
        }
    }

    private void handleRefund(ParsedCommand cmd) {
        convert(cmd.payloadNode(), RefundPaymentCommand.class);
        try {
            RefundCallOutcome outcome = paymentService.refund(cmd.orderId(), cmd.operationKey(), false);
            RefundResponse refund = outcome.response();

            transactionTemplate.executeWithoutResult(tx -> {
                Instant now = Instant.now(clock);
                if (refund.status() == RefundStatus.COMPLETED) {
                    completeWithReply(
                            cmd,
                            SagaContract.EVT_PAYMENT_REFUNDED,
                            new PaymentRefundedReply(refund.paymentId(), refund.orderId(), refund.gatewayRefundRef()),
                            now
                    );
                } else if (refund.status() == RefundStatus.FAILED) {
                    completeWithReply(
                            cmd,
                            SagaContract.EVT_PAYMENT_REFUND_FAILED,
                            new PaymentRefundFailedReply(refund.paymentId(), refund.orderId(), refund.failureReason(), false),
                            now
                    );
                } else {
                    // UNKNOWN or in-flight INITIATED: wait for PaymentReconciliationService to resolve refund!
                    inboxRepository.markWaitingReconciliation(cmd.messageId(), now);
                }
            });
        } catch (PaymentException ex) {
            transactionTemplate.executeWithoutResult(tx -> {
                Instant now = Instant.now(clock);
                completeWithReply(
                        cmd,
                        SagaContract.EVT_PAYMENT_REFUND_FAILED,
                        new PaymentRefundFailedReply(null, cmd.orderId(), ex.getErrorCode() + ": " + ex.getMessage(), false),
                        now
                );
            });
        }
    }

    private <T> void completeWithReply(ParsedCommand cmd, String replyType, T payload, Instant now) {
        UUID replyEventId = UUID.randomUUID();
        SagaMessage<T> envelope = new SagaMessage<>(
                replyEventId,
                cmd.orderId(),
                cmd.correlationId(),
                cmd.messageId(),
                cmd.operationKey(),
                replyType,
                SagaContract.SCHEMA_VERSION_V1,
                "payment-service",
                now,
                payload
        );
        String json = serialize(envelope);
        if (inboxRepository.markCompletedIfNotAlready(cmd.messageId(), replyEventId, replyType, json, now)) {
            paymentRepository.insertOutboxEvent(replyEventId, "Payment", cmd.orderId(), replyType, json, now);
        }
    }

    private ParsedCommand parseCommand(String rawJson) {
        if (rawJson == null || rawJson.isBlank()) {
            throw new IllegalArgumentException("Empty Kafka command payload");
        }
        try {
            JsonNode root = objectMapper.readTree(rawJson);
            UUID messageId = UUID.fromString(requireText(root, "messageId"));
            UUID orderId = UUID.fromString(requireText(root, "orderId"));
            UUID correlationId = root.hasNonNull("correlationId")
                    ? UUID.fromString(root.path("correlationId").asText())
                    : orderId;
            String messageType = requireText(root, "messageType");
            String operationKey = requireText(root, "operationKey");
            JsonNode payloadNode = root.get("payload");
            if (payloadNode == null || payloadNode.isNull()) {
                throw new IllegalArgumentException("Missing payload field");
            }
            return new ParsedCommand(messageId, orderId, correlationId, messageType, operationKey, payloadNode);
        } catch (IllegalArgumentException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new IllegalArgumentException("Malformed payment saga command JSON", ex);
        }
    }

    private <T> T convert(JsonNode node, Class<T> type) {
        try {
            return objectMapper.treeToValue(node, type);
        } catch (JsonProcessingException ex) {
            throw new IllegalArgumentException("Invalid payload for " + type.getSimpleName(), ex);
        }
    }

    private String serialize(Object obj) {
        try {
            return objectMapper.writeValueAsString(obj);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize payment saga reply", ex);
        }
    }

    private static String requireText(JsonNode node, String field) {
        JsonNode val = node.get(field);
        if (val == null || val.isNull() || val.asText().isBlank()) {
            throw new IllegalArgumentException("Missing required field: " + field);
        }
        return val.asText().trim();
    }

    private enum ClaimDecision { EXECUTE, REPLAYED }

    private record ParsedCommand(
            UUID messageId,
            UUID orderId,
            UUID correlationId,
            String messageType,
            String operationKey,
            JsonNode payloadNode
    ) {
    }
}
