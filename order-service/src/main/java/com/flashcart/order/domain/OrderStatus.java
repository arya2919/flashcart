package com.flashcart.order.domain;

import com.flashcart.order.api.error.OrderException;
import org.springframework.http.HttpStatus;

import java.util.EnumMap;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;

/**
 * Authoritative domain state machine for FlashCart orders.
 * Enforces legal transitions and terminal-state immutability.
 */
public enum OrderStatus {
    PENDING,
    INVENTORY_RESERVED,
    PAYMENT_PENDING,
    PAID,
    CONFIRMED,
    CANCELLED,
    FAILED;

    private static final Map<OrderStatus, Set<OrderStatus>> ALLOWED_TRANSITIONS = new EnumMap<>(OrderStatus.class);

    static {
        ALLOWED_TRANSITIONS.put(PENDING, EnumSet.of(INVENTORY_RESERVED, CANCELLED, FAILED));
        ALLOWED_TRANSITIONS.put(INVENTORY_RESERVED, EnumSet.of(PAYMENT_PENDING, CANCELLED, FAILED));
        ALLOWED_TRANSITIONS.put(PAYMENT_PENDING, EnumSet.of(PAID, CANCELLED, FAILED));
        ALLOWED_TRANSITIONS.put(PAID, EnumSet.of(CONFIRMED, CANCELLED, FAILED));
        ALLOWED_TRANSITIONS.put(CONFIRMED, EnumSet.noneOf(OrderStatus.class));
        ALLOWED_TRANSITIONS.put(CANCELLED, EnumSet.noneOf(OrderStatus.class));
        ALLOWED_TRANSITIONS.put(FAILED, EnumSet.noneOf(OrderStatus.class));
    }

    public boolean isTerminal() {
        return ALLOWED_TRANSITIONS.get(this).isEmpty();
    }

    public boolean canTransitionTo(OrderStatus target) {
        if (target == null) {
            return false;
        }
        return ALLOWED_TRANSITIONS.get(this).contains(target);
    }

    public void assertCanTransitionTo(OrderStatus target) {
        if (!canTransitionTo(target)) {
            throw new OrderException(
                    HttpStatus.CONFLICT,
                    "INVALID_ORDER_TRANSITION",
                    "Illegal order status transition from " + this + " to " + target
            );
        }
    }
}
