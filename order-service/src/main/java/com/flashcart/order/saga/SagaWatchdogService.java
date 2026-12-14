package com.flashcart.order.saga;

import com.flashcart.common.event.saga.SagaContract;
import com.flashcart.common.event.saga.SagaPayloads.ChargePaymentCommand;
import com.flashcart.common.event.saga.SagaPayloads.ConfirmInventoryCommand;
import com.flashcart.common.event.saga.SagaPayloads.RefundPaymentCommand;
import com.flashcart.common.event.saga.SagaPayloads.ReleaseInventoryCommand;
import com.flashcart.common.event.saga.SagaPayloads.ReserveInventoryCommand;
import com.flashcart.common.event.saga.SagaPayloads.ReserveInventoryItem;
import com.flashcart.order.config.OrderProperties;
import com.flashcart.order.domain.Order;
import com.flashcart.order.metrics.SagaMetrics;
import com.flashcart.order.saga.OrderSagaRepository.SagaStateRow;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Service
public class SagaWatchdogService {

    private static final Logger log = LoggerFactory.getLogger(SagaWatchdogService.class);

    private final OrderSagaRepository sagaRepository;
    private final SagaOrchestrator orchestrator;
    private final TransactionTemplate transactionTemplate;
    private final OrderProperties properties;
    private final SagaMetrics metrics;
    private final Clock clock;

    public SagaWatchdogService(
            OrderSagaRepository sagaRepository,
            SagaOrchestrator orchestrator,
            PlatformTransactionManager transactionManager,
            OrderProperties properties,
            SagaMetrics metrics,
            Clock clock
    ) {
        this.sagaRepository = sagaRepository;
        this.orchestrator = orchestrator;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
        this.properties = properties;
        this.metrics = metrics;
        this.clock = clock;
    }

    public int processTimedOutBatch() {
        return processTimedOutBatch(properties.saga().batchSize());
    }

    public int processTimedOutBatch(int batchSize) {
        Integer processed = transactionTemplate.execute(tx -> {
            Instant now = Instant.now(clock);
            List<SagaStateRow> timedOut = sagaRepository.lockTimedOutSagasSkipLocked(now, batchSize);
            if (timedOut.isEmpty()) {
                return 0;
            }
            for (SagaStateRow saga : timedOut) {
                Order order = sagaRepository.findOrderById(saga.orderId())
                        .orElseThrow(() -> new IllegalStateException("Order missing for saga: " + saga.orderId()));
                handleTimeout(saga, order, now);
            }
            return timedOut.size();
        });
        return processed != null ? processed : 0;
    }

    private void handleTimeout(SagaStateRow saga, Order order, Instant now) {
        if (saga.retryCount() < saga.maxRetries()) {
            int nextRetry = saga.retryCount() + 1;
            UUID cmdId = UUID.randomUUID();
            Instant nextDeadline = now.plusSeconds(orchestrator.backoffSeconds(nextRetry));

            sagaRepository.updateSagaState(
                    saga.orderId(), saga.version(), saga.currentStep(), saga.status(),
                    saga.expectedReply(), saga.expectedOperationKey(), cmdId, nextRetry,
                    nextDeadline, null, null, now
            );
            reEmitStepCommand(saga, order, cmdId, now);
            metrics.recordRetry(saga.currentStep().name());
            log.warn("Watchdog retried step={} retry={}/{} for orderId={}",
                    saga.currentStep(), nextRetry, saga.maxRetries(), saga.orderId());
            return;
        }

        // Retries exhausted — handle safely per step!
        switch (saga.status()) {
            case WAITING_INVENTORY_RESERVE -> {
                // Defensive release in case reserve succeeded on the last attempt
                UUID cmdId = UUID.randomUUID();
                String opKey = "release:" + order.id();
                String reason = "ReserveInventory timed out after " + saga.maxRetries() + " retries";
                Instant deadline = now.plusSeconds(properties.saga().stepTimeoutSeconds());
                sagaRepository.updateSagaState(
                        saga.orderId(), saga.version(), SagaStep.RELEASE_INVENTORY, SagaStatus.COMPENSATING_INVENTORY,
                        SagaContract.EVT_INVENTORY_RELEASED, opKey, cmdId, 0, deadline, null, reason, now
                );
                orchestrator.emitCommand(
                        cmdId, order.id(), saga.correlationId(), saga.lastCommandId(), opKey,
                        SagaContract.CMD_RELEASE_INVENTORY, new ReleaseInventoryCommand(order.id(), reason), now
                );
                metrics.recordCompensation("RELEASE_INVENTORY", "timeout_defensive");
            }
            case WAITING_INVENTORY_CONFIRM -> {
                // Payment was captured -> MUST refund payment!
                UUID cmdId = UUID.randomUUID();
                String opKey = "refund:" + order.id();
                String reason = "ConfirmInventory timed out after " + saga.maxRetries() + " retries";
                Instant deadline = now.plusSeconds(properties.saga().stepTimeoutSeconds());
                sagaRepository.updateSagaState(
                        saga.orderId(), saga.version(), SagaStep.REFUND_PAYMENT, SagaStatus.COMPENSATING_PAYMENT,
                        SagaContract.EVT_PAYMENT_REFUNDED, opKey, cmdId, 0, deadline, null, reason, now
                );
                orchestrator.emitCommand(
                        cmdId, order.id(), saga.correlationId(), saga.lastCommandId(), opKey,
                        SagaContract.CMD_REFUND_PAYMENT, new RefundPaymentCommand(order.id(), reason), now
                );
                metrics.recordCompensation("REFUND_PAYMENT", "timeout_confirm");
            }
            case WAITING_PAYMENT, COMPENSATING_INVENTORY, COMPENSATING_PAYMENT -> {
                // NEVER treat WAITING_PAYMENT timeout as DECLINED, and NEVER finalize FAILED while compensation unresolved!
                String reason = "Step " + saga.currentStep() + " exhausted " + saga.maxRetries() + " retries without reply";
                sagaRepository.updateSagaState(
                        saga.orderId(), saga.version(), SagaStep.MANUAL_INTERVENTION, SagaStatus.MANUAL_INTERVENTION,
                        null, null, null, saga.retryCount(), null, null, reason, now
                );
                metrics.recordManualIntervention(saga.currentStep().name());
                metrics.recordCompleted("manual_intervention");
                log.error("Watchdog escalated orderId={} to MANUAL_INTERVENTION: {}", saga.orderId(), reason);
            }
            default -> {
            }
        }
    }

    private void reEmitStepCommand(SagaStateRow saga, Order order, UUID cmdId, Instant now) {
        switch (saga.status()) {
            case WAITING_INVENTORY_RESERVE -> {
                List<ReserveInventoryItem> items = order.items().stream()
                        .map(i -> new ReserveInventoryItem(i.sku(), i.quantity()))
                        .toList();
                orchestrator.emitCommand(
                        cmdId, order.id(), saga.correlationId(), saga.lastCommandId(), saga.expectedOperationKey(),
                        SagaContract.CMD_RESERVE_INVENTORY, new ReserveInventoryCommand(order.id(), items), now
                );
            }
            case WAITING_PAYMENT -> orchestrator.emitCommand(
                    cmdId, order.id(), saga.correlationId(), saga.lastCommandId(), saga.expectedOperationKey(),
                    SagaContract.CMD_CHARGE_PAYMENT,
                    new ChargePaymentCommand(order.id(), order.totalCents(), order.currency()), now
            );
            case WAITING_INVENTORY_CONFIRM -> orchestrator.emitCommand(
                    cmdId, order.id(), saga.correlationId(), saga.lastCommandId(), saga.expectedOperationKey(),
                    SagaContract.CMD_CONFIRM_INVENTORY, new ConfirmInventoryCommand(order.id()), now
            );
            case COMPENSATING_INVENTORY -> orchestrator.emitCommand(
                    cmdId, order.id(), saga.correlationId(), saga.lastCommandId(), saga.expectedOperationKey(),
                    SagaContract.CMD_RELEASE_INVENTORY,
                    new ReleaseInventoryCommand(order.id(), saga.failureReason()), now
            );
            case COMPENSATING_PAYMENT -> orchestrator.emitCommand(
                    cmdId, order.id(), saga.correlationId(), saga.lastCommandId(), saga.expectedOperationKey(),
                    SagaContract.CMD_REFUND_PAYMENT,
                    new RefundPaymentCommand(order.id(), saga.failureReason()), now
            );
            default -> {
            }
        }
    }
}
