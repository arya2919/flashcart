package com.flashcart.inventory.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.common.event.saga.SagaContract;
import com.flashcart.common.event.saga.SagaMessage;
import com.flashcart.common.event.saga.SagaPayloads.InventoryReservationExpiredEvent;
import com.flashcart.inventory.api.dto.ReservationItemResponse;
import com.flashcart.inventory.config.InventoryProperties;
import com.flashcart.inventory.domain.ReservationStatus;
import com.flashcart.inventory.metrics.InventoryMetrics;
import com.flashcart.inventory.repository.InventoryJdbcRepository;
import com.flashcart.inventory.saga.InventorySagaRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

@Service
public class ReservationExpiryService {

    private static final Logger log = LoggerFactory.getLogger(ReservationExpiryService.class);

    private final InventoryJdbcRepository repository;
    private final InventorySagaRepository sagaRepository;
    private final ObjectMapper objectMapper;
    private final TransactionTemplate transactionTemplate;
    private final InventoryProperties properties;
    private final InventoryMetrics metrics;
    private final Clock clock;

    public ReservationExpiryService(
            InventoryJdbcRepository repository,
            InventorySagaRepository sagaRepository,
            ObjectMapper objectMapper,
            PlatformTransactionManager transactionManager,
            InventoryProperties properties,
            InventoryMetrics metrics,
            Clock clock
    ) {
        this.repository = repository;
        this.sagaRepository = sagaRepository;
        this.objectMapper = objectMapper;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
        this.properties = properties;
        this.metrics = metrics;
        this.clock = clock;
    }

    public SweepSummary expireDueReservations() {
        int batchSize = properties.expiry().batchSize();
        int maxBatches = properties.expiry().maxBatchesPerRun();

        int batchesExecuted = 0;
        int totalOrdersExpired = 0;
        int totalReservationsExpired = 0;

        for (int i = 0; i < maxBatches; i++) {
            BatchResult batch = expireNextBatch(batchSize);
            if (batch.ordersClaimed() == 0) {
                break;
            }
            batchesExecuted++;
            totalOrdersExpired += batch.ordersExpired();
            totalReservationsExpired += batch.reservationsExpired();

            if (batch.ordersClaimed() < batchSize) {
                break;
            }
        }

        return new SweepSummary(batchesExecuted, totalOrdersExpired, totalReservationsExpired);
    }

    public BatchResult expireNextBatch(int batchSize) {
        if (batchSize <= 0) {
            return BatchResult.EMPTY;
        }

        // Execute the entire order-level claim, state transition, and stock release in one ACID transaction.
        BatchResult committed = transactionTemplate.execute(tx -> {
            Instant now = Instant.now(clock);
            List<UUID> claimedOrderIds = repository.claimExpiredOrderIdsForUpdateSkipLocked(now, batchSize);
            if (claimedOrderIds.isEmpty()) {
                return BatchResult.EMPTY;
            }

            // Lock all HELD rows for claimed orders in deterministic sku ASC, id ASC order.
            List<ReservationItemResponse> lockedHeld = repository.lockHeldReservationsForOrders(claimedOrderIds);
            if (lockedHeld.isEmpty()) {
                return new BatchResult(claimedOrderIds.size(), 0, 0);
            }

            Map<UUID, List<ReservationItemResponse>> rowsByOrder = new LinkedHashMap<>();
            for (ReservationItemResponse row : lockedHeld) {
                rowsByOrder.computeIfAbsent(row.orderId(), k -> new ArrayList<>()).add(row);
            }

            // TreeMap guarantees deterministic sku ASC lock order on stock_item updates.
            Map<String, Integer> releaseQtyBySku = new TreeMap<>();
            int ordersExpired = 0;
            int reservationsExpired = 0;

            for (Map.Entry<UUID, List<ReservationItemResponse>> entry : rowsByOrder.entrySet()) {
                List<ReservationItemResponse> orderRows = entry.getValue();
                boolean allDue = orderRows.stream().allMatch(r -> !now.isBefore(r.expiresAt()));
                if (!allDue) {
                    // Never partially expire an order.
                    continue;
                }

                List<String> expiredSkus = new ArrayList<>(orderRows.size());
                for (ReservationItemResponse row : orderRows) {
                    int transitioned = repository.transitionReservationStatus(
                            row.id(), ReservationStatus.HELD, ReservationStatus.EXPIRED, now
                    );
                    if (transitioned != 1) {
                        throw new IllegalStateException(
                                "Failed to transition HELD reservation to EXPIRED: id=" + row.id()
                        );
                    }
                    releaseQtyBySku.merge(row.sku(), row.quantity(), Integer::sum);
                    expiredSkus.add(row.sku());
                    reservationsExpired++;
                }
                emitExpiryOutboxEvent(entry.getKey(), expiredSkus, now);
                ordersExpired++;
            }

            for (Map.Entry<String, Integer> skuEntry : releaseQtyBySku.entrySet()) {
                int updated = repository.releaseReservedStock(skuEntry.getKey(), skuEntry.getValue(), now);
                if (updated != 1) {
                    throw new IllegalStateException(
                            "Stock invariant violation releasing expired stock for sku="
                                    + skuEntry.getKey() + ", qty=" + skuEntry.getValue()
                    );
                }
            }

            return new BatchResult(claimedOrderIds.size(), ordersExpired, reservationsExpired);
        });

        BatchResult result = committed != null ? committed : BatchResult.EMPTY;
        // Post-commit only: if transactionTemplate.execute(...) rolled back or threw, this never runs.
        if (result.reservationsExpired() > 0) {
            metrics.recordExpiredReservations(result.reservationsExpired());
            log.info("Expired {} HELD reservation(s) across {} order(s)",
                    result.reservationsExpired(), result.ordersExpired());
        }
        return result;
    }

    private void emitExpiryOutboxEvent(UUID orderId, List<String> skus, Instant now) {
        UUID eventId = UUID.randomUUID();
        SagaMessage<InventoryReservationExpiredEvent> message = new SagaMessage<>(
                eventId,
                orderId,
                orderId,
                null,
                "expire:" + orderId,
                SagaContract.EVT_INVENTORY_RESERVATION_EXPIRED,
                SagaContract.SCHEMA_VERSION_V1,
                "inventory-service",
                now,
                new InventoryReservationExpiredEvent(orderId, skus, now)
        );
        try {
            String json = objectMapper.writeValueAsString(message);
            sagaRepository.insertOutboxEvent(eventId, orderId, SagaContract.EVT_INVENTORY_RESERVATION_EXPIRED, json, now);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize InventoryReservationExpired event", ex);
        }
    }

    public record BatchResult(int ordersClaimed, int ordersExpired, int reservationsExpired) {
        public static final BatchResult EMPTY = new BatchResult(0, 0, 0);
    }

    public record SweepSummary(int batchesExecuted, int ordersExpired, int reservationsExpired) {
    }
}
