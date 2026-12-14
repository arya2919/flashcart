package com.flashcart.order.domain;

import com.flashcart.order.api.error.OrderException;
import com.flashcart.order.domain.Order.OrderLine;
import com.flashcart.order.domain.Order.StatusTransition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.http.HttpStatus;

import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OrderStateMachineTest {

    private static final Instant T0 = Instant.parse("2026-12-11T12:00:00Z");
    private static final Instant T1 = Instant.parse("2026-12-11T12:01:00Z");

    private static final Set<String> LEGAL_PAIRS = Set.of(
            "PENDING->INVENTORY_RESERVED",
            "PENDING->CANCELLED",
            "PENDING->FAILED",
            "INVENTORY_RESERVED->PAYMENT_PENDING",
            "INVENTORY_RESERVED->CANCELLED",
            "INVENTORY_RESERVED->FAILED",
            "PAYMENT_PENDING->PAID",
            "PAYMENT_PENDING->CANCELLED",
            "PAYMENT_PENDING->FAILED",
            "PAID->CONFIRMED",
            "PAID->CANCELLED",
            "PAID->FAILED"
    );

    static Stream<Arguments> legalTransitions() {
        return Stream.of(OrderStatus.values())
                .flatMap(from -> Stream.of(OrderStatus.values())
                        .filter(to -> LEGAL_PAIRS.contains(from + "->" + to))
                        .map(to -> Arguments.of(from, to)));
    }

    static Stream<Arguments> illegalTransitions() {
        return Stream.of(OrderStatus.values())
                .flatMap(from -> Stream.of(OrderStatus.values())
                        .filter(to -> !LEGAL_PAIRS.contains(from + "->" + to))
                        .map(to -> Arguments.of(from, to)));
    }

    @ParameterizedTest(name = "legal: {0} -> {1}")
    @MethodSource("legalTransitions")
    void allowsEveryLegalTransitionAndIncrementsVersionAndHistory(OrderStatus from, OrderStatus to) {
        assertThat(from.canTransitionTo(to)).isTrue();

        Order order = reconstituteInStatus(from);
        long initialVersion = order.version();
        int initialHistorySize = order.history().size();

        StatusTransition entry = order.transitionTo(to, "Transition to " + to, "SAGA_ORCHESTRATOR", T1);

        assertThat(order.status()).isEqualTo(to);
        assertThat(order.version()).isEqualTo(initialVersion + 1);
        assertThat(order.updatedAt()).isEqualTo(T1);
        assertThat(order.history()).hasSize(initialHistorySize + 1);
        assertThat(entry.previousStatus()).isEqualTo(from);
        assertThat(entry.newStatus()).isEqualTo(to);
        assertThat(entry.changedBy()).isEqualTo("SAGA_ORCHESTRATOR");
    }

    @ParameterizedTest(name = "illegal: {0} -> {1}")
    @MethodSource("illegalTransitions")
    void rejectsEveryIllegalTransitionWith409Conflict(OrderStatus from, OrderStatus to) {
        assertThat(from.canTransitionTo(to)).isFalse();

        Order order = reconstituteInStatus(from);
        long initialVersion = order.version();
        int initialHistorySize = order.history().size();

        assertThatThrownBy(() -> order.transitionTo(to, "Illegal jump", "TEST", T1))
                .isInstanceOf(OrderException.class)
                .satisfies(ex -> {
                    OrderException oe = (OrderException) ex;
                    assertThat(oe.getStatus()).isEqualTo(HttpStatus.CONFLICT);
                    assertThat(oe.getErrorCode()).isEqualTo("INVALID_ORDER_TRANSITION");
                });

        assertThat(order.status()).isEqualTo(from);
        assertThat(order.version()).isEqualTo(initialVersion);
        assertThat(order.history()).hasSize(initialHistorySize);
    }

    @Test
    void identifiesTerminalStatesCorrectly() {
        assertThat(OrderStatus.CONFIRMED.isTerminal()).isTrue();
        assertThat(OrderStatus.CANCELLED.isTerminal()).isTrue();
        assertThat(OrderStatus.FAILED.isTerminal()).isTrue();

        assertThat(OrderStatus.PENDING.isTerminal()).isFalse();
        assertThat(OrderStatus.INVENTORY_RESERVED.isTerminal()).isFalse();
        assertThat(OrderStatus.PAYMENT_PENDING.isTerminal()).isFalse();
        assertThat(OrderStatus.PAID.isTerminal()).isFalse();
    }

    private static Order reconstituteInStatus(OrderStatus status) {
        UUID orderId = UUID.randomUUID();
        OrderLine line = OrderLine.create(UUID.randomUUID(), "SKU-1", "Widget", 1500L, 2);
        return Order.reconstitute(
                orderId,
                "user-1",
                status,
                3000L,
                "USD",
                1L,
                T0,
                T0,
                List.of(line),
                List.of(new StatusTransition(UUID.randomUUID(), orderId, null, OrderStatus.PENDING, "init", "USER:user-1", T0))
        );
    }
}
