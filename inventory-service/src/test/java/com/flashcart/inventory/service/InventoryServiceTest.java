package com.flashcart.inventory.service;

import com.flashcart.inventory.api.dto.ReservationItemResponse;
import com.flashcart.inventory.api.dto.ReserveItemRequest;
import com.flashcart.inventory.api.dto.ReserveRequest;
import com.flashcart.inventory.api.error.InventoryException;
import com.flashcart.inventory.config.InventoryProperties;
import com.flashcart.inventory.domain.ReservationStatus;
import com.flashcart.inventory.metrics.InventoryMetrics;
import com.flashcart.inventory.repository.InventoryJdbcRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class InventoryServiceTest {

    private static final Instant FIXED_NOW = Instant.parse("2026-12-11T12:00:00Z");

    private InventoryJdbcRepository repository;
    private InventoryService service;

    @BeforeEach
    void setUp() {
        repository = mock(InventoryJdbcRepository.class);
        InventoryProperties props = InventoryProperties.withDefaultExpiry(15L);
        InventoryMetrics metrics = new InventoryMetrics(new SimpleMeterRegistry());
        service = new InventoryService(repository, props, metrics, Clock.fixed(FIXED_NOW, ZoneOffset.UTC));
    }

    @Test
    void validatesItemsDuplicateSkusAndIdempotencyKey() {
        UUID orderId = UUID.randomUUID();
        assertThatThrownBy(() -> service.reserve(new ReserveRequest(orderId, List.of()), "idem-1"))
                .isInstanceOf(InventoryException.class)
                .satisfies(ex -> assertThat(((InventoryException) ex).getStatus()).isEqualTo(HttpStatus.BAD_REQUEST));

        assertThatThrownBy(() -> service.reserve(
                new ReserveRequest(orderId, List.of(
                        new ReserveItemRequest("SKU-A", 1),
                        new ReserveItemRequest("SKU-A", 2)
                )), "idem-dup"))
                .isInstanceOf(InventoryException.class)
                .satisfies(ex -> {
                    InventoryException ie = (InventoryException) ex;
                    assertThat(ie.getErrorCode()).isEqualTo("DUPLICATE_SKU");
                    assertThat(ie.getSku()).isEqualTo("SKU-A");
                });

        assertThatThrownBy(() -> service.reserve(
                new ReserveRequest(orderId, List.of(new ReserveItemRequest("SKU-A", 1))), "  "))
                .isInstanceOf(InventoryException.class)
                .satisfies(ex -> assertThat(((InventoryException) ex).getErrorCode()).isEqualTo("MISSING_IDEMPOTENCY_KEY"));
    }

    @Test
    void canonicalizesItemsAndComputesOrderIndependentFingerprint() {
        UUID orderId = UUID.randomUUID();
        List<InventoryService.CanonicalItem> orderAB = service.canonicalizeItems(List.of(
                new ReserveItemRequest("SKU-B", 2),
                new ReserveItemRequest("SKU-A", 1)
        ));
        List<InventoryService.CanonicalItem> orderBA = service.canonicalizeItems(List.of(
                new ReserveItemRequest("SKU-A", 1),
                new ReserveItemRequest("SKU-B", 2)
        ));

        assertThat(orderAB).extracting(InventoryService.CanonicalItem::sku).containsExactly("SKU-A", "SKU-B");
        assertThat(InventoryService.computeFingerprint(orderId, orderAB))
                .isEqualTo(InventoryService.computeFingerprint(orderId, orderBA));
    }

    @Test
    void rejectsConfirmOnExpiredHeldReservationAndReleaseOnConfirmedReservation() {
        UUID orderId = UUID.randomUUID();
        Instant past = FIXED_NOW.minusSeconds(60);

        when(repository.lockOrderReservationsForUpdate(orderId)).thenReturn(List.of(
                new ReservationItemResponse(UUID.randomUUID(), orderId, "SKU-EXP", 1,
                        ReservationStatus.HELD, past, past.minusSeconds(900), past.minusSeconds(900))
        ));

        assertThatThrownBy(() -> service.confirm(orderId))
                .isInstanceOf(InventoryException.class)
                .satisfies(ex -> {
                    InventoryException ie = (InventoryException) ex;
                    assertThat(ie.getStatus()).isEqualTo(HttpStatus.CONFLICT);
                    assertThat(ie.getErrorCode()).isEqualTo("RESERVATION_EXPIRED");
                    assertThat(ie.getSku()).isEqualTo("SKU-EXP");
                });

        UUID confirmedOrderId = UUID.randomUUID();
        Instant future = FIXED_NOW.plusSeconds(600);
        when(repository.lockOrderReservationsForUpdate(confirmedOrderId)).thenReturn(List.of(
                new ReservationItemResponse(UUID.randomUUID(), confirmedOrderId, "SKU-CONF", 2,
                        ReservationStatus.CONFIRMED, future, FIXED_NOW, FIXED_NOW)
        ));

        assertThatThrownBy(() -> service.release(confirmedOrderId))
                .isInstanceOf(InventoryException.class)
                .satisfies(ex -> {
                    InventoryException ie = (InventoryException) ex;
                    assertThat(ie.getStatus()).isEqualTo(HttpStatus.CONFLICT);
                    assertThat(ie.getErrorCode()).isEqualTo("RESERVATION_ALREADY_CONFIRMED");
                });
    }
}
