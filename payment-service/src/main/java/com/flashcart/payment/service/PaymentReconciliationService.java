package com.flashcart.payment.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.common.event.saga.SagaContract;
import com.flashcart.common.event.saga.SagaMessage;
import com.flashcart.common.event.saga.SagaPayloads.PaymentCapturedReply;
import com.flashcart.common.event.saga.SagaPayloads.PaymentDeclinedReply;
import com.flashcart.common.event.saga.SagaPayloads.PaymentRefundFailedReply;
import com.flashcart.common.event.saga.SagaPayloads.PaymentRefundedReply;
import com.flashcart.payment.client.PaymentGatewayClient;
import com.flashcart.payment.client.PaymentGatewayClient.GatewayLookupResult;
import com.flashcart.payment.client.PaymentGatewayClient.GatewayRefundLookupResult;
import com.flashcart.payment.config.PaymentProperties;
import com.flashcart.payment.domain.PaymentStatus;
import com.flashcart.payment.domain.RefundStatus;
import com.flashcart.payment.metrics.PaymentMetrics;
import com.flashcart.payment.repository.PaymentJdbcRepository;
import com.flashcart.payment.repository.PaymentJdbcRepository.PaymentRow;
import com.flashcart.payment.repository.PaymentJdbcRepository.RefundRow;
import com.flashcart.payment.saga.PaymentSagaInboxRepository;
import com.flashcart.payment.saga.PaymentSagaInboxRepository.CommandInboxRow;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Service
public class PaymentReconciliationService {

    private static final Logger log = LoggerFactory.getLogger(PaymentReconciliationService.class);

    private final PaymentJdbcRepository repository;
    private final PaymentSagaInboxRepository sagaInboxRepository;
    private final PaymentGatewayClient gatewayClient;
    private final PaymentService paymentService;
    private final ObjectMapper objectMapper;
    private final TransactionTemplate transactionTemplate;
    private final PaymentProperties properties;
    private final PaymentMetrics metrics;
    private final Clock clock;

    public PaymentReconciliationService(
            PaymentJdbcRepository repository,
            PaymentSagaInboxRepository sagaInboxRepository,
            PaymentGatewayClient gatewayClient,
            PaymentService paymentService,
            ObjectMapper objectMapper,
            PlatformTransactionManager transactionManager,
            PaymentProperties properties,
            PaymentMetrics metrics,
            Clock clock
    ) {
        this.repository = repository;
        this.sagaInboxRepository = sagaInboxRepository;
        this.gatewayClient = gatewayClient;
        this.paymentService = paymentService;
        this.objectMapper = objectMapper;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
        this.properties = properties;
        this.metrics = metrics;
        this.clock = clock;
    }

    public ReconciliationSummary reconcileDue() {
        int batchSize = properties.reconciliation().batchSize();
        int maxBatches = properties.reconciliation().maxBatchesPerRun();

        int paymentsResolved = 0;
        int refundsResolved = 0;

        for (int i = 0; i < maxBatches; i++) {
            int claimed = reconcilePaymentBatch(batchSize);
            paymentsResolved += claimed;
            if (claimed < batchSize) {
                break;
            }
        }

        for (int i = 0; i < maxBatches; i++) {
            int claimed = reconcileRefundBatch(batchSize);
            refundsResolved += claimed;
            if (claimed < batchSize) {
                break;
            }
        }

        return new ReconciliationSummary(paymentsResolved, refundsResolved);
    }

    public int reconcilePaymentBatch(int batchSize) {
        // TxA: Claim disjoint batch with FOR UPDATE SKIP LOCKED + lease bump, then release DB lock before HTTP lookup!
        List<PaymentRow> claimed = transactionTemplate.execute(tx -> {
            Instant now = Instant.now(clock);
            Instant staleCutoff = now.minusSeconds(properties.reconciliation().staleInitiatedSeconds());
            Instant leaseCutoff = now.minusSeconds(properties.reconciliation().leaseSeconds());
            return repository.claimPaymentsForReconciliation(staleCutoff, leaseCutoff, now, batchSize);
        });
        if (claimed == null || claimed.isEmpty()) {
            return 0;
        }

        int resolvedCount = 0;
        for (PaymentRow row : claimed) {
            // Gateway lookup strictly OUTSIDE any PostgreSQL transaction!
            GatewayLookupResult lookup = gatewayClient.lookupCharge(row.gatewayIdempotencyKey());
            boolean resolved = applyChargeLookup(row, lookup);
            if (resolved) {
                resolvedCount++;
            }
        }
        return resolvedCount;
    }

    public int reconcileRefundBatch(int batchSize) {
        List<RefundRow> claimed = transactionTemplate.execute(tx -> {
            Instant now = Instant.now(clock);
            Instant staleCutoff = now.minusSeconds(properties.reconciliation().staleInitiatedSeconds());
            Instant leaseCutoff = now.minusSeconds(properties.reconciliation().leaseSeconds());
            return repository.claimRefundsForReconciliation(staleCutoff, leaseCutoff, now, batchSize);
        });
        if (claimed == null || claimed.isEmpty()) {
            return 0;
        }

        int resolvedCount = 0;
        for (RefundRow row : claimed) {
            GatewayRefundLookupResult lookup = gatewayClient.lookupRefund(row.gatewayIdempotencyKey());
            boolean resolved = applyRefundLookup(row, lookup);
            if (resolved) {
                resolvedCount++;
            }
        }
        return resolvedCount;
    }

    private boolean applyChargeLookup(PaymentRow leasedRow, GatewayLookupResult lookup) {
        if (lookup.type() == PaymentGatewayClient.LookupType.UNAVAILABLE) {
            metrics.recordReconciliationOutcome("charge", "failed_retry");
            return false;
        }

        PaymentStatus targetStatus;
        String eventType;
        String failureReason = null;
        String metricOutcome;

        switch (lookup.type()) {
            case CAPTURED -> {
                targetStatus = PaymentStatus.CAPTURED;
                eventType = "PaymentCaptured";
                metricOutcome = "captured";
            }
            case DECLINED -> {
                targetStatus = PaymentStatus.DECLINED;
                eventType = "PaymentDeclined";
                failureReason = lookup.reason();
                metricOutcome = "declined";
            }
            case NOT_FOUND -> {
                targetStatus = PaymentStatus.DECLINED;
                eventType = "PaymentDeclined";
                failureReason = "GATEWAY_TIMEOUT_NOT_PROCESSED";
                metricOutcome = "not_found_declined";
            }
            default -> {
                return false;
            }
        }

        final String finalReason = failureReason;
        Boolean applied = transactionTemplate.execute(tx -> {
            Instant now = Instant.now(clock);
            leasedRow.status().assertCanTransitionTo(targetStatus);
            int updated = repository.updatePaymentOutcome(
                    leasedRow.id(), leasedRow.version(), targetStatus,
                    lookup.gatewayRef(), finalReason, now
            );
            if (updated == 1) {
                Optional<CommandInboxRow> waitingCmd = sagaInboxRepository.findWaitingByOrderAndType(
                        leasedRow.orderId(), SagaContract.CMD_CHARGE_PAYMENT
                );
                if (waitingCmd.isPresent()) {
                    emitCorrelatedChargeReply(waitingCmd.get(), leasedRow, targetStatus, lookup.gatewayRef(), finalReason, now);
                } else {
                    paymentService.writeOutboxEvent(
                            leasedRow.id(), leasedRow.orderId(), leasedRow.amountCents(), leasedRow.currency(),
                            targetStatus, lookup.gatewayRef(), finalReason, leasedRow.version() + 1,
                            eventType, now
                    );
                }
                return true;
            }
            return false;
        });

        if (Boolean.TRUE.equals(applied)) {
            metrics.recordReconciliationOutcome("charge", metricOutcome);
            log.info("Reconciled payment id={} orderId={} -> {}", leasedRow.id(), leasedRow.orderId(), targetStatus);
            return true;
        }
        return false;
    }

    private boolean applyRefundLookup(RefundRow leasedRow, GatewayRefundLookupResult lookup) {
        if (lookup.type() == PaymentGatewayClient.RefundLookupType.UNAVAILABLE) {
            metrics.recordReconciliationOutcome("refund", "failed_retry");
            return false;
        }

        RefundStatus targetRefundStatus;
        String failureReason = null;
        String metricOutcome;

        switch (lookup.type()) {
            case COMPLETED -> {
                targetRefundStatus = RefundStatus.COMPLETED;
                metricOutcome = "refunded";
            }
            case FAILED -> {
                targetRefundStatus = RefundStatus.FAILED;
                failureReason = lookup.reason();
                metricOutcome = "declined";
            }
            case NOT_FOUND -> {
                targetRefundStatus = RefundStatus.FAILED;
                failureReason = "GATEWAY_REFUND_NOT_PROCESSED";
                metricOutcome = "not_found_declined";
            }
            default -> {
                return false;
            }
        }

        final String finalReason = failureReason;
        Boolean applied = transactionTemplate.execute(tx -> {
            Instant now = Instant.now(clock);
            int updated = repository.updateRefundOutcome(
                    leasedRow.id(), leasedRow.version(), targetRefundStatus,
                    lookup.gatewayRefundRef(), finalReason, now
            );
            if (updated == 1 && targetRefundStatus == RefundStatus.COMPLETED) {
                PaymentRow payment = repository.findById(leasedRow.paymentId())
                        .orElseThrow(() -> new IllegalStateException("Payment missing during refund reconciliation"));
                if (payment.status() == PaymentStatus.CAPTURED) {
                    payment.status().assertCanTransitionTo(PaymentStatus.REFUNDED);
                    int payUpdated = repository.updatePaymentOutcome(
                            payment.id(), payment.version(), PaymentStatus.REFUNDED,
                            payment.gatewayRef(), null, now
                    );
                    if (payUpdated == 1) {
                        Optional<CommandInboxRow> waitingCmd = sagaInboxRepository.findWaitingByOrderAndType(
                                payment.orderId(), SagaContract.CMD_REFUND_PAYMENT
                        );
                        if (waitingCmd.isPresent()) {
                            emitCorrelatedRefundReply(waitingCmd.get(), payment, true, lookup.gatewayRefundRef(), null, now);
                        } else {
                            paymentService.writeOutboxEvent(
                                    payment.id(), payment.orderId(), payment.amountCents(), payment.currency(),
                                    PaymentStatus.REFUNDED, lookup.gatewayRefundRef(), null,
                                    payment.version() + 1, "PaymentRefunded", now
                            );
                        }
                    }
                }
                return true;
            }
            if (updated == 1 && targetRefundStatus == RefundStatus.FAILED) {
                Optional<CommandInboxRow> waitingCmd = sagaInboxRepository.findWaitingByOrderAndType(
                        leasedRow.orderId(), SagaContract.CMD_REFUND_PAYMENT
                );
                if (waitingCmd.isPresent()) {
                    PaymentRow payment = repository.findById(leasedRow.paymentId()).orElse(null);
                    if (payment != null) {
                        emitCorrelatedRefundReply(waitingCmd.get(), payment, false, null, finalReason, now);
                    }
                }
            }
            return updated == 1;
        });

        if (Boolean.TRUE.equals(applied)) {
            metrics.recordReconciliationOutcome("refund", metricOutcome);
            log.info("Reconciled refund id={} orderId={} -> {}", leasedRow.id(), leasedRow.orderId(), targetRefundStatus);
            return true;
        }
        return false;
    }

    private void emitCorrelatedChargeReply(
            CommandInboxRow cmd,
            PaymentRow payment,
            PaymentStatus status,
            String gatewayRef,
            String failureReason,
            Instant now
    ) {
        UUID replyId = UUID.randomUUID();
        String replyType = status == PaymentStatus.CAPTURED
                ? SagaContract.EVT_PAYMENT_CAPTURED
                : SagaContract.EVT_PAYMENT_DECLINED;
        Object payload = status == PaymentStatus.CAPTURED
                ? new PaymentCapturedReply(payment.id(), payment.orderId(), payment.amountCents(), payment.currency(), gatewayRef)
                : new PaymentDeclinedReply(payment.id(), payment.orderId(), failureReason);
        SagaMessage<Object> envelope = new SagaMessage<>(
                replyId, cmd.orderId(), cmd.correlationId(), cmd.messageId(), cmd.operationKey(),
                replyType, SagaContract.SCHEMA_VERSION_V1, "payment-service", now, payload
        );
        String json = serialize(envelope);
        if (sagaInboxRepository.markCompletedIfNotAlready(cmd.messageId(), replyId, replyType, json, now)) {
            repository.insertOutboxEvent(replyId, "Payment", cmd.orderId(), replyType, json, now);
        }
    }

    private void emitCorrelatedRefundReply(
            CommandInboxRow cmd,
            PaymentRow payment,
            boolean succeeded,
            String gatewayRefundRef,
            String failureReason,
            Instant now
    ) {
        UUID replyId = UUID.randomUUID();
        String replyType = succeeded ? SagaContract.EVT_PAYMENT_REFUNDED : SagaContract.EVT_PAYMENT_REFUND_FAILED;
        Object payload = succeeded
                ? new PaymentRefundedReply(payment.id(), payment.orderId(), gatewayRefundRef)
                : new PaymentRefundFailedReply(payment.id(), payment.orderId(), failureReason, false);
        SagaMessage<Object> envelope = new SagaMessage<>(
                replyId, cmd.orderId(), cmd.correlationId(), cmd.messageId(), cmd.operationKey(),
                replyType, SagaContract.SCHEMA_VERSION_V1, "payment-service", now, payload
        );
        String json = serialize(envelope);
        if (sagaInboxRepository.markCompletedIfNotAlready(cmd.messageId(), replyId, replyType, json, now)) {
            repository.insertOutboxEvent(replyId, "Payment", cmd.orderId(), replyType, json, now);
        }
    }

    private String serialize(Object obj) {
        try {
            return objectMapper.writeValueAsString(obj);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize correlated payment saga reply", ex);
        }
    }

    public record ReconciliationSummary(int paymentsResolved, int refundsResolved) {
    }
}
