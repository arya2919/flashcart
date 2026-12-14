package com.flashcart.order.domain;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * Domain aggregate for an Order. Owns state transitions, version monotonicity,
 * and append-only status history generation.
 */
public final class Order {

    private final UUID id;
    private final String userId;
    private OrderStatus status;
    private final long totalCents;
    private final String currency;
    private long version;
    private final Instant createdAt;
    private Instant updatedAt;
    private final List<OrderLine> items;
    private final List<StatusTransition> history;

    private Order(
            UUID id,
            String userId,
            OrderStatus status,
            long totalCents,
            String currency,
            long version,
            Instant createdAt,
            Instant updatedAt,
            List<OrderLine> items,
            List<StatusTransition> history
    ) {
        this.id = Objects.requireNonNull(id, "id");
        this.userId = Objects.requireNonNull(userId, "userId");
        this.status = Objects.requireNonNull(status, "status");
        this.totalCents = totalCents;
        this.currency = Objects.requireNonNull(currency, "currency");
        this.version = version;
        this.createdAt = Objects.requireNonNull(createdAt, "createdAt");
        this.updatedAt = Objects.requireNonNull(updatedAt, "updatedAt");
        this.items = List.copyOf(items);
        this.history = new ArrayList<>(history);
    }

    public static Order createPending(
            UUID id,
            String userId,
            String currency,
            List<OrderLine> items,
            Instant now
    ) {
        if (items == null || items.isEmpty()) {
            throw new IllegalArgumentException("Order must contain at least one item");
        }
        long totalCents = 0L;
        for (OrderLine item : items) {
            totalCents = Math.addExact(totalCents, item.lineTotalCents());
        }
        StatusTransition initial = new StatusTransition(
                UUID.randomUUID(),
                id,
                null,
                OrderStatus.PENDING,
                "Order created and validated against catalog",
                "USER:" + userId,
                now
        );
        return new Order(
                id,
                userId,
                OrderStatus.PENDING,
                totalCents,
                currency,
                0L,
                now,
                now,
                items,
                List.of(initial)
        );
    }

    public static Order reconstitute(
            UUID id,
            String userId,
            OrderStatus status,
            long totalCents,
            String currency,
            long version,
            Instant createdAt,
            Instant updatedAt,
            List<OrderLine> items,
            List<StatusTransition> history
    ) {
        return new Order(id, userId, status, totalCents, currency, version, createdAt, updatedAt, items, history);
    }

    public StatusTransition transitionTo(OrderStatus target, String reason, String changedBy, Instant now) {
        Objects.requireNonNull(target, "target");
        if (reason == null || reason.isBlank()) {
            throw new IllegalArgumentException("reason must not be blank");
        }
        if (changedBy == null || changedBy.isBlank()) {
            throw new IllegalArgumentException("changedBy must not be blank");
        }
        Objects.requireNonNull(now, "now");

        this.status.assertCanTransitionTo(target);
        OrderStatus previous = this.status;
        this.status = target;
        this.version++;
        this.updatedAt = now;

        StatusTransition entry = new StatusTransition(
                UUID.randomUUID(),
                this.id,
                previous,
                target,
                reason.trim(),
                changedBy.trim(),
                now
        );
        this.history.add(entry);
        return entry;
    }

    public UUID id() {
        return id;
    }

    public String userId() {
        return userId;
    }

    public OrderStatus status() {
        return status;
    }

    public long totalCents() {
        return totalCents;
    }

    public String currency() {
        return currency;
    }

    public long version() {
        return version;
    }

    public Instant createdAt() {
        return createdAt;
    }

    public Instant updatedAt() {
        return updatedAt;
    }

    public List<OrderLine> items() {
        return items;
    }

    public List<StatusTransition> history() {
        return Collections.unmodifiableList(history);
    }

    public record OrderLine(
            UUID id,
            UUID productId,
            String sku,
            String nameSnapshot,
            long unitPriceCents,
            int quantity,
            long lineTotalCents
    ) {
        public static OrderLine create(UUID productId, String sku, String nameSnapshot, long unitPriceCents, int quantity) {
            if (unitPriceCents < 0) {
                throw new IllegalArgumentException("unitPriceCents must be >= 0");
            }
            if (quantity <= 0 || quantity > 99) {
                throw new IllegalArgumentException("quantity must be between 1 and 99");
            }
            long lineTotal = Math.multiplyExact(unitPriceCents, (long) quantity);
            return new OrderLine(UUID.randomUUID(), productId, sku, nameSnapshot, unitPriceCents, quantity, lineTotal);
        }
    }

    public record StatusTransition(
            UUID id,
            UUID orderId,
            OrderStatus previousStatus,
            OrderStatus newStatus,
            String reason,
            String changedBy,
            Instant createdAt
    ) {
    }
}
