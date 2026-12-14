package com.flashcart.payment.gateway.sim;

public enum SimOutcomeMode {
    SUCCESS,
    DECLINE,
    CHARGE_BEFORE_TIMEOUT,
    SERVER_ERROR
}
