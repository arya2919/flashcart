package com.flashcart.order.tracking;

import com.flashcart.order.domain.OrderStatus;
import com.flashcart.order.saga.SagaStatus;

import java.util.Objects;

/**
 * Customer-facing order tracking statuses projected from internal {@link OrderStatus}
 * and {@link SagaStatus} without leaking internal Saga/compensation/error details.
 */
public enum PublicOrderStatus {
    Placed("Your order has been placed and is awaiting processing.", false),
    Processing("Your order is being processed.", false),
    Confirmed("Your order has been confirmed.", true),
    Cancelled("Your order was cancelled.", true);

    private final String defaultMessage;
    private final boolean terminal;

    PublicOrderStatus(String defaultMessage, boolean terminal) {
        this.defaultMessage = defaultMessage;
        this.terminal = terminal;
    }

    public String defaultMessage() {
        return defaultMessage;
    }

    public boolean isTerminal() {
        return terminal;
    }

    /**
     * Exhaustively maps internal {@link OrderStatus} and optional {@link SagaStatus}.
     * Any unresolved compensation or manual intervention stays non-terminal ({@link #Processing}).
     */
    public static PublicOrderStatus from(OrderStatus orderStatus, SagaStatus sagaStatus) {
        Objects.requireNonNull(orderStatus, "orderStatus is required");
        if (isUnresolvedCompensation(sagaStatus)) {
            return Processing;
        }
        return switch (orderStatus) {
            case PENDING -> Placed;
            case INVENTORY_RESERVED, PAYMENT_PENDING, PAID -> Processing;
            case CONFIRMED -> Confirmed;
            case CANCELLED, FAILED -> Cancelled;
        };
    }

    public static String customerMessage(OrderStatus orderStatus, SagaStatus sagaStatus) {
        PublicOrderStatus publicStatus = from(orderStatus, sagaStatus);
        if (publicStatus == Cancelled && orderStatus == OrderStatus.FAILED) {
            return "Your order could not be completed and was cancelled.";
        }
        return publicStatus.defaultMessage();
    }

    public static boolean isUnresolvedCompensation(SagaStatus sagaStatus) {
        return sagaStatus == SagaStatus.COMPENSATING_INVENTORY
                || sagaStatus == SagaStatus.COMPENSATING_PAYMENT
                || sagaStatus == SagaStatus.MANUAL_INTERVENTION;
    }
}
