package com.flashcart.payment.domain;

import com.flashcart.payment.api.error.PaymentException;
import org.springframework.http.HttpStatus;

import java.util.EnumMap;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;

public enum PaymentStatus {
    INITIATED,
    AUTHORIZED,
    CAPTURED,
    DECLINED,
    REFUNDED,
    UNKNOWN;

    private static final Map<PaymentStatus, Set<PaymentStatus>> ALLOWED_TRANSITIONS = new EnumMap<>(PaymentStatus.class);

    static {
        ALLOWED_TRANSITIONS.put(INITIATED, EnumSet.of(AUTHORIZED, CAPTURED, DECLINED, UNKNOWN));
        ALLOWED_TRANSITIONS.put(AUTHORIZED, EnumSet.of(CAPTURED, DECLINED, UNKNOWN));
        ALLOWED_TRANSITIONS.put(CAPTURED, EnumSet.of(REFUNDED));
        ALLOWED_TRANSITIONS.put(UNKNOWN, EnumSet.of(AUTHORIZED, CAPTURED, DECLINED));
        ALLOWED_TRANSITIONS.put(DECLINED, EnumSet.noneOf(PaymentStatus.class));
        ALLOWED_TRANSITIONS.put(REFUNDED, EnumSet.noneOf(PaymentStatus.class));
    }

    public boolean isTerminal() {
        return ALLOWED_TRANSITIONS.get(this).isEmpty();
    }

    public boolean canTransitionTo(PaymentStatus target) {
        return target != null && ALLOWED_TRANSITIONS.get(this).contains(target);
    }

    public void assertCanTransitionTo(PaymentStatus target) {
        if (!canTransitionTo(target)) {
            throw new PaymentException(
                    HttpStatus.CONFLICT,
                    "INVALID_PAYMENT_TRANSITION",
                    "Illegal payment transition from " + this + " to " + target
            );
        }
    }
}
