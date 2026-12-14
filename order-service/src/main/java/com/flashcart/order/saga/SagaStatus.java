package com.flashcart.order.saga;

public enum SagaStatus {
    WAITING_INVENTORY_RESERVE,
    WAITING_PAYMENT,
    WAITING_INVENTORY_CONFIRM,
    COMPENSATING_INVENTORY,
    COMPENSATING_PAYMENT,
    COMPLETED,
    FAILED,
    MANUAL_INTERVENTION;

    public boolean isTerminal() {
        return this == COMPLETED || this == FAILED || this == MANUAL_INTERVENTION;
    }
}
