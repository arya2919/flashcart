package com.flashcart.order.tracking;

import com.flashcart.order.domain.OrderStatus;
import com.flashcart.order.saga.SagaStatus;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import static org.assertj.core.api.Assertions.assertThat;

class PublicOrderStatusTest {

    @ParameterizedTest
    @EnumSource(OrderStatus.class)
    void mapsEveryInternalOrderStatusExhaustivelyWithoutNulls(OrderStatus internal) {
        PublicOrderStatus mapped = PublicOrderStatus.from(internal, null);
        String message = PublicOrderStatus.customerMessage(internal, null);

        assertThat(mapped).isNotNull();
        assertThat(message).isNotBlank();
        switch (internal) {
            case PENDING -> assertThat(mapped).isEqualTo(PublicOrderStatus.Placed);
            case INVENTORY_RESERVED, PAYMENT_PENDING, PAID -> assertThat(mapped).isEqualTo(PublicOrderStatus.Processing);
            case CONFIRMED -> assertThat(mapped).isEqualTo(PublicOrderStatus.Confirmed);
            case CANCELLED, FAILED -> assertThat(mapped).isEqualTo(PublicOrderStatus.Cancelled);
        }
    }

    @Test
    void keepsUnresolvedCompensationAndManualInterventionNonTerminalProcessing() {
        SagaStatus[] unresolved = {
                SagaStatus.COMPENSATING_INVENTORY,
                SagaStatus.COMPENSATING_PAYMENT,
                SagaStatus.MANUAL_INTERVENTION
        };
        for (SagaStatus sagaStatus : unresolved) {
            for (OrderStatus orderStatus : OrderStatus.values()) {
                PublicOrderStatus mapped = PublicOrderStatus.from(orderStatus, sagaStatus);
                assertThat(mapped).isEqualTo(PublicOrderStatus.Processing);
                assertThat(mapped.isTerminal()).isFalse();
            }
        }
    }

    @Test
    void matchesIfNoneMatchSupportsStrongWeakWildcardAndLists() {
        String etag = "\"abc123\"";
        assertThat(OrderTrackingService.matchesIfNoneMatch("\"abc123\"", etag)).isTrue();
        assertThat(OrderTrackingService.matchesIfNoneMatch("W/\"abc123\"", etag)).isTrue();
        assertThat(OrderTrackingService.matchesIfNoneMatch("\"other\", \"abc123\"", etag)).isTrue();
        assertThat(OrderTrackingService.matchesIfNoneMatch("*", etag)).isTrue();
        assertThat(OrderTrackingService.matchesIfNoneMatch("\"different\"", etag)).isFalse();
        assertThat(OrderTrackingService.matchesIfNoneMatch(null, etag)).isFalse();
    }
}
