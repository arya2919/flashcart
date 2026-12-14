package com.flashcart.payment.domain;

import com.flashcart.payment.api.error.PaymentException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.http.HttpStatus;

import java.util.Set;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaymentStateMachineTest {

    private static final Set<String> LEGAL_EDGES = Set.of(
            "INITIATED->AUTHORIZED",
            "INITIATED->CAPTURED",
            "INITIATED->DECLINED",
            "INITIATED->UNKNOWN",
            "AUTHORIZED->CAPTURED",
            "AUTHORIZED->DECLINED",
            "AUTHORIZED->UNKNOWN",
            "CAPTURED->REFUNDED",
            "UNKNOWN->AUTHORIZED",
            "UNKNOWN->CAPTURED",
            "UNKNOWN->DECLINED"
    );

    static Stream<Arguments> legalTransitions() {
        return Stream.of(PaymentStatus.values())
                .flatMap(from -> Stream.of(PaymentStatus.values())
                        .filter(to -> LEGAL_EDGES.contains(from + "->" + to))
                        .map(to -> Arguments.of(from, to)));
    }

    static Stream<Arguments> illegalTransitions() {
        return Stream.of(PaymentStatus.values())
                .flatMap(from -> Stream.of(PaymentStatus.values())
                        .filter(to -> !LEGAL_EDGES.contains(from + "->" + to))
                        .map(to -> Arguments.of(from, to)));
    }

    @ParameterizedTest(name = "legal: {0} -> {1}")
    @MethodSource("legalTransitions")
    void allowsEveryLegalPaymentTransition(PaymentStatus from, PaymentStatus to) {
        assertThat(from.canTransitionTo(to)).isTrue();
        assertThatCode(() -> from.assertCanTransitionTo(to)).doesNotThrowAnyException();
    }

    @ParameterizedTest(name = "illegal: {0} -> {1}")
    @MethodSource("illegalTransitions")
    void rejectsEveryIllegalPaymentTransitionWith409(PaymentStatus from, PaymentStatus to) {
        assertThat(from.canTransitionTo(to)).isFalse();
        assertThatThrownBy(() -> from.assertCanTransitionTo(to))
                .isInstanceOf(PaymentException.class)
                .satisfies(ex -> {
                    PaymentException pe = (PaymentException) ex;
                    assertThat(pe.getStatus()).isEqualTo(HttpStatus.CONFLICT);
                    assertThat(pe.getErrorCode()).isEqualTo("INVALID_PAYMENT_TRANSITION");
                });
    }

    @Test
    void identifiesTerminalStatesCorrectly() {
        assertThat(PaymentStatus.DECLINED.isTerminal()).isTrue();
        assertThat(PaymentStatus.REFUNDED.isTerminal()).isTrue();

        assertThat(PaymentStatus.INITIATED.isTerminal()).isFalse();
        assertThat(PaymentStatus.AUTHORIZED.isTerminal()).isFalse();
        assertThat(PaymentStatus.CAPTURED.isTerminal()).isFalse();
        assertThat(PaymentStatus.UNKNOWN.isTerminal()).isFalse();
    }
}
