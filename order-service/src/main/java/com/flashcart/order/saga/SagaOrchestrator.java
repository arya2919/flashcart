package com.flashcart.order.saga;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.common.event.EventEnvelope;
import com.flashcart.common.event.saga.SagaContract;
import com.flashcart.common.event.saga.SagaMessage;
import com.flashcart.common.event.saga.SagaPayloads.ChargePaymentCommand;
import com.flashcart.common.event.saga.SagaPayloads.ConfirmInventoryCommand;
import com.flashcart.common.event.saga.SagaPayloads.InventoryConfirmFailedReply;
import com.flashcart.common.event.saga.SagaPayloads.InventoryReleaseFailedReply;
import com.flashcart.common.event.saga.SagaPayloads.InventoryReservationFailedReply;
import com.flashcart.common.event.saga.SagaPayloads.InventoryReservedReply;
import com.flashcart.common.event.saga.SagaPayloads.PaymentDeclinedReply;
import com.flashcart.common.event.saga.SagaPayloads.PaymentRefundFailedReply;
import com.flashcart.common.event.saga.SagaPayloads.ReleaseInventoryCommand;
import com.flashcart.common.event.saga.SagaPayloads.RefundPaymentCommand;
import com.flashcart.common.event.saga.SagaPayloads.ReserveInventoryCommand;
import com.flashcart.common.event.saga.SagaPayloads.ReserveInventoryItem;
import com.flashcart.order.config.OrderProperties;
import com.flashcart.order.domain.Order;
import com.flashcart.order.domain.Order.StatusTransition;
import com.flashcart.order.domain.OrderStatus;
import com.flashcart.order.metrics.SagaMetrics;
import com.flashcart.order.repository.OrderJdbcRepository;
import com.flashcart.order.saga.OrderSagaRepository.SagaStateRow;
import com.flashcart.order.sse.OrderSsePublisher;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

@Service
public class SagaOrchestrator {

    private static final Logger log = LoggerFactory.getLogger(SagaOrchestrator.class);
    private static final String ACTOR_ORCHESTRATOR = "SAGA_ORCHESTRATOR";

    private final OrderSagaRepository sagaRepository;
    private final OrderJdbcRepository orderRepository;
    private final TransactionTemplate transactionTemplate;
    private final ObjectMapper objectMapper;
    private final OrderProperties properties;
    private final SagaMetrics metrics;
    private final OrderSsePublisher ssePublisher;
    private final Tracer tracer;
    private final Clock clock;

    public SagaOrchestrator(
            OrderSagaRepository sagaRepository,
            OrderJdbcRepository orderRepository,
            PlatformTransactionManager transactionManager,
            ObjectMapper objectMapper,
            OrderProperties properties,
            SagaMetrics metrics,
            OrderSsePublisher ssePublisher,
            ObjectProvider<Tracer> tracerProvider,
            Clock clock
    ) {
        this.sagaRepository = sagaRepository;
        this.orderRepository = orderRepository;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
        this.objectMapper = objectMapper;
        this.properties = properties;
        this.metrics = metrics;
        this.ssePublisher = ssePublisher;
        this.tracer = tracerProvider.getIfAvailable();
        this.clock = clock;
    }

    /**
     * Called inside OrderService.createOrder's ACID transaction to atomically persist saga_state
     * and the initial ReserveInventory outbox command alongside the new PENDING order.
     */
    public void initiateSagaInCurrentTransaction(Order order, Instant now) {
        UUID cmdId = UUID.randomUUID();
        String opKey = "reserve:" + order.id();
        Instant deadline = now.plusSeconds(properties.saga().stepTimeoutSeconds());

        SagaStateRow initial = new SagaStateRow(
                order.id(),
                SagaStep.RESERVE_INVENTORY,
                SagaStatus.WAITING_INVENTORY_RESERVE,
                SagaContract.EVT_INVENTORY_RESERVED,
                opKey,
                order.id(),
                cmdId,
                0,
                properties.saga().maxRetries(),
                deadline,
                null,
                null,
                0L,
                now,
                now
        );
        sagaRepository.insertSagaState(initial);
        tagCurrentSpan(order.id(), order.id(), SagaStep.RESERVE_INVENTORY.name());

        List<ReserveInventoryItem> items = order.items().stream()
                .map(i -> new ReserveInventoryItem(i.sku(), i.quantity()))
                .toList();
        emitCommand(
                cmdId,
                order.id(),
                order.id(),
                null,
                opKey,
                SagaContract.CMD_RESERVE_INVENTORY,
                new ReserveInventoryCommand(order.id(), items),
                now
        );
        metrics.recordStarted();
    }

    public void handleRawReply(String rawJson) {
        ParsedReply reply = parseReply(rawJson);
        tagCurrentSpan(reply.orderId(), reply.correlationId(), reply.messageType());

        transactionTemplate.executeWithoutResult(tx -> {
            Instant now = Instant.now(clock);
            boolean claimed = sagaRepository.claimInbox(
                    reply.messageId(), reply.orderId(), reply.messageType(), reply.correlationId(), now
            );
            if (!claimed) {
                log.debug("Ignoring duplicate saga reply messageId={} type={}", reply.messageId(), reply.messageType());
                return;
            }

            Optional<SagaStateRow> optSaga = sagaRepository.lockSagaStateForUpdate(reply.orderId());
            if (optSaga.isEmpty()) {
                log.warn("Received saga reply {} for unknown orderId={}; ignoring", reply.messageType(), reply.orderId());
                return;
            }
            SagaStateRow saga = optSaga.get();
            Order order = sagaRepository.findOrderById(reply.orderId())
                    .orElseThrow(() -> new IllegalStateException("Order missing for saga orderId=" + reply.orderId()));

            // Validate correlationId (InventoryReservationExpired uses orderId as correlationId)
            if (!SagaContract.EVT_INVENTORY_RESERVATION_EXPIRED.equals(reply.messageType())
                    && !saga.correlationId().equals(reply.correlationId())) {
                log.warn("Ignoring reply {} with mismatched correlationId={} (expected={}) for orderId={}",
                        reply.messageType(), reply.correlationId(), saga.correlationId(), reply.orderId());
                return;
            }

            // Defensive post-failure protection: a late PaymentCaptured arriving after FAILED/CANCELLED MUST refund!
            if (SagaContract.EVT_PAYMENT_CAPTURED.equals(reply.messageType())
                    && (saga.status() == SagaStatus.FAILED || order.status() == OrderStatus.FAILED || order.status() == OrderStatus.CANCELLED)) {
                triggerDefensiveLateRefund(saga, order, reply, now);
                return;
            }

            if (saga.status().isTerminal()) {
                log.info("Ignoring late reply {} for already-terminal saga orderId={} status={}",
                        reply.messageType(), saga.orderId(), saga.status());
                return;
            }

            // Asynchronous inventory expiry during WAITING_PAYMENT: never prematurely fail while payment may be UNKNOWN!
            if (SagaContract.EVT_INVENTORY_RESERVATION_EXPIRED.equals(reply.messageType())) {
                handleAsyncReservationExpired(saga, now);
                return;
            }

            // Validate operationKey matches active step
            if (saga.expectedOperationKey() != null && !saga.expectedOperationKey().equals(reply.operationKey())) {
                log.info("Ignoring stale/reordered reply {} with operationKey={} (expected={}) for orderId={}",
                        reply.messageType(), reply.operationKey(), saga.expectedOperationKey(), saga.orderId());
                return;
            }

            switch (saga.status()) {
                case WAITING_INVENTORY_RESERVE -> handleInventoryReserveReply(saga, order, reply, now);
                case WAITING_PAYMENT -> handlePaymentReply(saga, order, reply, now);
                case WAITING_INVENTORY_CONFIRM -> handleInventoryConfirmReply(saga, order, reply, now);
                case COMPENSATING_INVENTORY -> handleInventoryReleaseReply(saga, order, reply, now);
                case COMPENSATING_PAYMENT -> handlePaymentRefundReply(saga, order, reply, now);
                default -> log.info("Ignoring reply {} in status {}", reply.messageType(), saga.status());
            }
        });
    }

    private void handleInventoryReserveReply(SagaStateRow saga, Order order, ParsedReply reply, Instant now) {
        if (SagaContract.EVT_INVENTORY_RESERVED.equals(reply.messageType())) {
            InventoryReservedReply payload = convert(reply.payloadNode(), InventoryReservedReply.class);
            transitionOrder(order, OrderStatus.INVENTORY_RESERVED, "Inventory reserved", now);
            transitionOrder(order, OrderStatus.PAYMENT_PENDING, "Initiating payment charge", now);

            UUID cmdId = UUID.randomUUID();
            String opKey = "charge:" + order.id();
            Instant deadline = now.plusSeconds(properties.saga().stepTimeoutSeconds());
            sagaRepository.updateSagaState(
                    saga.orderId(), saga.version(), SagaStep.CHARGE_PAYMENT, SagaStatus.WAITING_PAYMENT,
                    SagaContract.EVT_PAYMENT_CAPTURED, opKey, cmdId, 0, deadline,
                    payload.expiresAt(), null, now
            );
            emitCommand(
                    cmdId, order.id(), saga.correlationId(), reply.messageId(), opKey,
                    SagaContract.CMD_CHARGE_PAYMENT,
                    new ChargePaymentCommand(order.id(), order.totalCents(), order.currency()),
                    now
            );
        } else if (SagaContract.EVT_INVENTORY_RESERVATION_FAILED.equals(reply.messageType())) {
            InventoryReservationFailedReply payload = convert(reply.payloadNode(), InventoryReservationFailedReply.class);
            String reason = payload.errorCode() + ": " + payload.reason();
            transitionOrder(order, OrderStatus.FAILED, reason, now);
            sagaRepository.updateSagaState(
                    saga.orderId(), saga.version(), SagaStep.COMPENSATED, SagaStatus.FAILED,
                    null, null, null, saga.retryCount(), null, null, reason, now
            );
            emitOrderLifecycleEvent(order, "OrderFailed", reason, now);
            metrics.recordCompleted("failed");
        } else {
            log.info("Ignoring unexpected reply {} while WAITING_INVENTORY_RESERVE for orderId={}",
                    reply.messageType(), saga.orderId());
        }
    }

    private void handlePaymentReply(SagaStateRow saga, Order order, ParsedReply reply, Instant now) {
        if (SagaContract.EVT_PAYMENT_CAPTURED.equals(reply.messageType())) {
            transitionOrder(order, OrderStatus.PAID, "Payment captured", now);

            UUID cmdId = UUID.randomUUID();
            String opKey = "confirm:" + order.id();
            Instant deadline = now.plusSeconds(properties.saga().stepTimeoutSeconds());
            sagaRepository.updateSagaState(
                    saga.orderId(), saga.version(), SagaStep.CONFIRM_INVENTORY, SagaStatus.WAITING_INVENTORY_CONFIRM,
                    SagaContract.EVT_INVENTORY_CONFIRMED, opKey, cmdId, 0, deadline, null, null, now
            );
            emitCommand(
                    cmdId, order.id(), saga.correlationId(), reply.messageId(), opKey,
                    SagaContract.CMD_CONFIRM_INVENTORY,
                    new ConfirmInventoryCommand(order.id()),
                    now
            );
        } else if (SagaContract.EVT_PAYMENT_DECLINED.equals(reply.messageType())) {
            PaymentDeclinedReply payload = convert(reply.payloadNode(), PaymentDeclinedReply.class);
            String reason = "Payment declined: " + payload.reason();
            // Do NOT finalize orders.status to FAILED until ReleaseInventory compensation is confirmed!
            UUID cmdId = UUID.randomUUID();
            String opKey = "release:" + order.id();
            Instant deadline = now.plusSeconds(properties.saga().stepTimeoutSeconds());
            sagaRepository.updateSagaState(
                    saga.orderId(), saga.version(), SagaStep.RELEASE_INVENTORY, SagaStatus.COMPENSATING_INVENTORY,
                    SagaContract.EVT_INVENTORY_RELEASED, opKey, cmdId, 0, deadline, null, reason, now
            );
            emitCommand(
                    cmdId, order.id(), saga.correlationId(), reply.messageId(), opKey,
                    SagaContract.CMD_RELEASE_INVENTORY,
                    new ReleaseInventoryCommand(order.id(), reason),
                    now
            );
            metrics.recordCompensation("RELEASE_INVENTORY", "started");
        } else {
            log.info("Ignoring unexpected reply {} while WAITING_PAYMENT for orderId={}",
                    reply.messageType(), saga.orderId());
        }
    }

    private void handleInventoryConfirmReply(SagaStateRow saga, Order order, ParsedReply reply, Instant now) {
        if (SagaContract.EVT_INVENTORY_CONFIRMED.equals(reply.messageType())) {
            transitionOrder(order, OrderStatus.CONFIRMED, "Inventory confirmed and order fulfilled", now);
            sagaRepository.updateSagaState(
                    saga.orderId(), saga.version(), SagaStep.COMPLETED, SagaStatus.COMPLETED,
                    null, null, null, saga.retryCount(), null, null, null, now
            );
            emitOrderLifecycleEvent(order, "OrderConfirmed", "Checkout completed", now);
            metrics.recordCompleted("confirmed");
        } else if (SagaContract.EVT_INVENTORY_CONFIRM_FAILED.equals(reply.messageType())) {
            InventoryConfirmFailedReply payload = convert(reply.payloadNode(), InventoryConfirmFailedReply.class);
            String reason = "Inventory confirm failed (" + payload.errorCode() + "): " + payload.reason();
            // Do NOT finalize orders.status to FAILED until RefundPayment compensation is confirmed!
            UUID cmdId = UUID.randomUUID();
            String opKey = "refund:" + order.id();
            Instant deadline = now.plusSeconds(properties.saga().stepTimeoutSeconds());
            sagaRepository.updateSagaState(
                    saga.orderId(), saga.version(), SagaStep.REFUND_PAYMENT, SagaStatus.COMPENSATING_PAYMENT,
                    SagaContract.EVT_PAYMENT_REFUNDED, opKey, cmdId, 0, deadline, null, reason, now
            );
            emitCommand(
                    cmdId, order.id(), saga.correlationId(), reply.messageId(), opKey,
                    SagaContract.CMD_REFUND_PAYMENT,
                    new RefundPaymentCommand(order.id(), reason),
                    now
            );
            metrics.recordCompensation("REFUND_PAYMENT", "started");
        } else {
            log.info("Ignoring unexpected reply {} while WAITING_INVENTORY_CONFIRM for orderId={}",
                    reply.messageType(), saga.orderId());
        }
    }

    private void handleInventoryReleaseReply(SagaStateRow saga, Order order, ParsedReply reply, Instant now) {
        if (SagaContract.EVT_INVENTORY_RELEASED.equals(reply.messageType())) {
            String reason = saga.failureReason() != null ? saga.failureReason() : "Inventory released after failure";
            if (!order.status().isTerminal()) {
                transitionOrder(order, OrderStatus.FAILED, reason, now);
            }
            sagaRepository.updateSagaState(
                    saga.orderId(), saga.version(), SagaStep.COMPENSATED, SagaStatus.FAILED,
                    null, null, null, saga.retryCount(), null, null, reason, now
            );
            emitOrderLifecycleEvent(order, "OrderFailed", reason, now);
            metrics.recordCompensation("RELEASE_INVENTORY", "succeeded");
            metrics.recordCompleted("failed");
        } else if (SagaContract.EVT_INVENTORY_RELEASE_FAILED.equals(reply.messageType())) {
            InventoryReleaseFailedReply payload = convert(reply.payloadNode(), InventoryReleaseFailedReply.class);
            if (payload.retryable() && saga.retryCount() < saga.maxRetries()) {
                UUID cmdId = UUID.randomUUID();
                int nextRetry = saga.retryCount() + 1;
                Instant deadline = now.plusSeconds(backoffSeconds(nextRetry));
                sagaRepository.updateSagaState(
                        saga.orderId(), saga.version(), SagaStep.RELEASE_INVENTORY, SagaStatus.COMPENSATING_INVENTORY,
                        SagaContract.EVT_INVENTORY_RELEASED, saga.expectedOperationKey(), cmdId, nextRetry,
                        deadline, null, payload.reason(), now
                );
                emitCommand(
                        cmdId, order.id(), saga.correlationId(), reply.messageId(), saga.expectedOperationKey(),
                        SagaContract.CMD_RELEASE_INVENTORY,
                        new ReleaseInventoryCommand(order.id(), payload.reason()),
                        now
                );
                metrics.recordRetry("RELEASE_INVENTORY");
            } else {
                // Escalate to MANUAL_INTERVENTION without prematurely finalizing orders.status to FAILED!
                String reason = "Compensation ReleaseInventory failed: " + payload.errorCode() + " - " + payload.reason();
                sagaRepository.updateSagaState(
                        saga.orderId(), saga.version(), SagaStep.MANUAL_INTERVENTION, SagaStatus.MANUAL_INTERVENTION,
                        null, null, null, saga.retryCount(), null, null, reason, now
                );
                metrics.recordCompensation("RELEASE_INVENTORY", "failed");
                metrics.recordManualIntervention("RELEASE_INVENTORY");
                metrics.recordCompleted("manual_intervention");
                log.error("Escalated saga orderId={} to MANUAL_INTERVENTION: {}", saga.orderId(), reason);
            }
        }
    }

    private void handlePaymentRefundReply(SagaStateRow saga, Order order, ParsedReply reply, Instant now) {
        if (SagaContract.EVT_PAYMENT_REFUNDED.equals(reply.messageType())) {
            String reason = saga.failureReason() != null ? saga.failureReason() : "Payment refunded after failure";
            if (!order.status().isTerminal()) {
                transitionOrder(order, OrderStatus.FAILED, reason, now);
            }
            sagaRepository.updateSagaState(
                    saga.orderId(), saga.version(), SagaStep.COMPENSATED, SagaStatus.FAILED,
                    null, null, null, saga.retryCount(), null, null, reason, now
            );
            emitOrderLifecycleEvent(order, "OrderFailed", reason, now);
            metrics.recordCompensation("REFUND_PAYMENT", "succeeded");
            metrics.recordCompleted("failed");
        } else if (SagaContract.EVT_PAYMENT_REFUND_FAILED.equals(reply.messageType())) {
            PaymentRefundFailedReply payload = convert(reply.payloadNode(), PaymentRefundFailedReply.class);
            if (payload.retryable() && saga.retryCount() < saga.maxRetries()) {
                UUID cmdId = UUID.randomUUID();
                int nextRetry = saga.retryCount() + 1;
                Instant deadline = now.plusSeconds(backoffSeconds(nextRetry));
                sagaRepository.updateSagaState(
                        saga.orderId(), saga.version(), SagaStep.REFUND_PAYMENT, SagaStatus.COMPENSATING_PAYMENT,
                        SagaContract.EVT_PAYMENT_REFUNDED, saga.expectedOperationKey(), cmdId, nextRetry,
                        deadline, null, payload.reason(), now
                );
                emitCommand(
                        cmdId, order.id(), saga.correlationId(), reply.messageId(), saga.expectedOperationKey(),
                        SagaContract.CMD_REFUND_PAYMENT,
                        new RefundPaymentCommand(order.id(), payload.reason()),
                        now
                );
                metrics.recordRetry("REFUND_PAYMENT");
            } else {
                String reason = "Compensation RefundPayment failed: " + payload.reason();
                sagaRepository.updateSagaState(
                        saga.orderId(), saga.version(), SagaStep.MANUAL_INTERVENTION, SagaStatus.MANUAL_INTERVENTION,
                        null, null, null, saga.retryCount(), null, null, reason, now
                );
                metrics.recordCompensation("REFUND_PAYMENT", "failed");
                metrics.recordManualIntervention("REFUND_PAYMENT");
                metrics.recordCompleted("manual_intervention");
                log.error("Escalated saga orderId={} to MANUAL_INTERVENTION: {}", saga.orderId(), reason);
            }
        }
    }

    private void handleAsyncReservationExpired(SagaStateRow saga, Instant now) {
        if (saga.status() == SagaStatus.WAITING_PAYMENT) {
            // Do NOT fail order while payment may still be UNKNOWN! Wait for authoritative PaymentCaptured/Declined.
            sagaRepository.updateSagaState(
                    saga.orderId(), saga.version(), saga.currentStep(), saga.status(),
                    saga.expectedReply(), saga.expectedOperationKey(), saga.lastCommandId(),
                    saga.retryCount(), saga.stepDeadlineAt(), saga.reservationExpiresAt(),
                    "RESERVATION_EXPIRED_DURING_PAYMENT", now
            );
            log.warn("Inventory reservation expired during WAITING_PAYMENT for orderId={}; awaiting payment resolution",
                    saga.orderId());
        } else {
            log.info("Ignoring InventoryReservationExpired in saga status={} for orderId={}", saga.status(), saga.orderId());
        }
    }

    private void triggerDefensiveLateRefund(SagaStateRow saga, Order order, ParsedReply reply, Instant now) {
        UUID cmdId = UUID.randomUUID();
        String opKey = "refund:" + order.id();
        String reason = "Defensive refund for late PaymentCaptured on terminal order status=" + order.status();
        Instant deadline = now.plusSeconds(properties.saga().stepTimeoutSeconds());
        sagaRepository.updateSagaState(
                saga.orderId(), saga.version(), SagaStep.REFUND_PAYMENT, SagaStatus.COMPENSATING_PAYMENT,
                SagaContract.EVT_PAYMENT_REFUNDED, opKey, cmdId, 0, deadline, null, reason, now
        );
        emitCommand(
                cmdId, order.id(), saga.correlationId(), reply.messageId(), opKey,
                SagaContract.CMD_REFUND_PAYMENT,
                new RefundPaymentCommand(order.id(), reason),
                now
        );
        metrics.recordCompensation("REFUND_PAYMENT", "defensive_late_capture");
        log.warn("Triggered defensive RefundPayment for late PaymentCaptured on orderId={}", order.id());
    }

    private void transitionOrder(Order order, OrderStatus target, String reason, Instant now) {
        long prevVersion = order.version();
        Instant effectiveNow = now.isAfter(order.updatedAt()) ? now : order.updatedAt().plusMillis(1);
        StatusTransition historyEntry = order.transitionTo(target, reason, ACTOR_ORCHESTRATOR, effectiveNow);
        sagaRepository.updateOrderStatus(order.id(), prevVersion, target, effectiveNow);
        long eventSeq = orderRepository.insertStatusHistory(historyEntry);
        ssePublisher.publishAfterCommit(order.id(), eventSeq, target, null, effectiveNow);
    }

    public <T> void emitCommand(
            UUID messageId,
            UUID orderId,
            UUID correlationId,
            UUID causationId,
            String operationKey,
            String commandType,
            T payload,
            Instant now
    ) {
        SagaMessage<T> envelope = new SagaMessage<>(
                messageId, orderId, correlationId, causationId, operationKey,
                commandType, SagaContract.SCHEMA_VERSION_V1, "order-service", now, payload
        );
        orderRepository.insertOutboxEvent(messageId, "Order", orderId, commandType, serialize(envelope), now);
    }

    private void emitOrderLifecycleEvent(Order order, String eventType, String reason, Instant now) {
        UUID eventId = UUID.randomUUID();
        Map<String, Object> payload = Map.of(
                "orderId", order.id(),
                "userId", order.userId(),
                "status", order.status().name(),
                "totalCents", order.totalCents(),
                "currency", order.currency(),
                "version", order.version(),
                "reason", reason
        );
        EventEnvelope<Map<String, Object>> envelope = new EventEnvelope<>(
                eventId, eventType, "order-service", now, payload
        );
        orderRepository.insertOutboxEvent(eventId, "Order", order.id(), eventType, serialize(envelope), now);
    }

    long backoffSeconds(int retryCount) {
        long base = properties.saga().stepTimeoutSeconds();
        return base * (1L << Math.min(retryCount - 1, 4));
    }

    private void tagCurrentSpan(UUID orderId, UUID correlationId, String detail) {
        if (tracer == null) {
            return;
        }
        Span current = tracer.currentSpan();
        if (current == null) {
            return;
        }
        if (orderId != null) {
            current.tag("flashcart.order_id", orderId.toString());
        }
        if (correlationId != null) {
            current.tag("flashcart.correlation_id", correlationId.toString());
        }
        if (detail != null) {
            current.tag("flashcart.saga_step", detail);
        }
    }

    private ParsedReply parseReply(String rawJson) {
        if (rawJson == null || rawJson.isBlank()) {
            throw new IllegalArgumentException("Empty saga reply payload");
        }
        try {
            JsonNode root = objectMapper.readTree(rawJson);
            UUID messageId = UUID.fromString(requireText(root, "messageId"));
            UUID orderId = UUID.fromString(requireText(root, "orderId"));
            UUID correlationId = root.hasNonNull("correlationId")
                    ? UUID.fromString(root.path("correlationId").asText())
                    : orderId;
            String operationKey = requireText(root, "operationKey");
            String messageType = requireText(root, "messageType");
            JsonNode payloadNode = root.get("payload");
            if (payloadNode == null || payloadNode.isNull()) {
                throw new IllegalArgumentException("Missing payload field");
            }
            return new ParsedReply(messageId, orderId, correlationId, operationKey, messageType, payloadNode);
        } catch (IllegalArgumentException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new IllegalArgumentException("Malformed saga reply JSON", ex);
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
            throw new IllegalStateException("Failed to serialize saga message", ex);
        }
    }

    private static String requireText(JsonNode node, String field) {
        JsonNode val = node.get(field);
        if (val == null || val.isNull() || val.asText().isBlank()) {
            throw new IllegalArgumentException("Missing required field: " + field);
        }
        return val.asText().trim();
    }

    private record ParsedReply(
            UUID messageId,
            UUID orderId,
            UUID correlationId,
            String operationKey,
            String messageType,
            JsonNode payloadNode
    ) {
    }
}
