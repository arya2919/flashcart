package com.flashcart.order.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.order.api.dto.CreateOrderItemRequest;
import com.flashcart.order.api.dto.CreateOrderRequest;
import com.flashcart.order.api.error.OrderException;
import com.flashcart.order.client.CatalogClient;
import com.flashcart.order.client.CatalogProductDto;
import com.flashcart.order.config.OrderProperties;
import com.flashcart.order.metrics.OrderMetrics;
import com.flashcart.order.repository.OrderJdbcRepository;
import com.flashcart.order.saga.SagaOrchestrator;
import com.flashcart.order.sse.OrderSsePublisher;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.transaction.PlatformTransactionManager;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class OrderServiceUnitTest {

    private static final Instant FIXED_NOW = Instant.parse("2026-12-11T12:00:00Z");

    private OrderJdbcRepository repository;
    private CatalogClient catalogClient;
    private OrderService service;

    @BeforeEach
    void setUp() {
        repository = mock(OrderJdbcRepository.class);
        catalogClient = mock(CatalogClient.class);
        PlatformTransactionManager txManager = mock(PlatformTransactionManager.class);
        service = new OrderService(
                repository,
                catalogClient,
                mock(SagaOrchestrator.class),
                txManager,
                new ObjectMapper().findAndRegisterModules(),
                OrderProperties.defaults(),
                new OrderMetrics(new SimpleMeterRegistry()),
                mock(OrderSsePublisher.class),
                Clock.fixed(FIXED_NOW, ZoneOffset.UTC)
        );
    }

    @Test
    void computesOrderIndependentFingerprintAndDetectsExpectedPriceChanges() {
        UUID p1 = UUID.fromString("00000000-0000-0000-0000-000000000001");
        UUID p2 = UUID.fromString("00000000-0000-0000-0000-000000000002");

        List<OrderService.CanonicalRequestItem> listAB = service.canonicalizeItems(List.of(
                new CreateOrderItemRequest(p2, 2, 500L),
                new CreateOrderItemRequest(p1, 1, 1000L)
        ));
        List<OrderService.CanonicalRequestItem> listBA = service.canonicalizeItems(List.of(
                new CreateOrderItemRequest(p1, 1, 1000L),
                new CreateOrderItemRequest(p2, 2, 500L)
        ));
        List<OrderService.CanonicalRequestItem> changedPrice = service.canonicalizeItems(List.of(
                new CreateOrderItemRequest(p1, 1, 1200L),
                new CreateOrderItemRequest(p2, 2, 500L)
        ));

        String fpAB = OrderService.computeFingerprint("user-1", "USD", listAB);
        String fpBA = OrderService.computeFingerprint("user-1", "USD", listBA);
        String fpChanged = OrderService.computeFingerprint("user-1", "USD", changedPrice);

        assertThat(fpAB).isEqualTo(fpBA).hasSize(64);
        assertThat(fpAB).isNotEqualTo(fpChanged);
    }

    @Test
    void rejectsDuplicateProductsInvalidQuantitiesAndMonetaryOverflow() {
        UUID p1 = UUID.randomUUID();
        assertThatThrownBy(() -> service.createOrder(
                "user-1", "idem-dup",
                new CreateOrderRequest(List.of(
                        new CreateOrderItemRequest(p1, 1),
                        new CreateOrderItemRequest(p1, 2)
                ))
        ))
                .isInstanceOf(OrderException.class)
                .satisfies(ex -> assertThat(((OrderException) ex).getErrorCode()).isEqualTo("DUPLICATE_PRODUCT"));

        assertThatThrownBy(() -> service.createOrder(
                "user-1", "idem-qty",
                new CreateOrderRequest(List.of(new CreateOrderItemRequest(p1, 100)))
        ))
                .isInstanceOf(OrderException.class)
                .satisfies(ex -> assertThat(((OrderException) ex).getStatus()).isEqualTo(HttpStatus.BAD_REQUEST));

        when(repository.findIdempotency("user-1", "idem-overflow")).thenReturn(Optional.empty());
        when(catalogClient.fetchProduct(p1)).thenReturn(
                new CatalogProductDto(p1, "SKU-HUGE", "Huge Item", Long.MAX_VALUE / 2 + 10, "USD", "ACTIVE", 1L)
        );
        assertThatThrownBy(() -> service.createOrder(
                "user-1", "idem-overflow",
                new CreateOrderRequest(List.of(new CreateOrderItemRequest(p1, 2)))
        ))
                .isInstanceOf(OrderException.class)
                .satisfies(ex -> {
                    OrderException oe = (OrderException) ex;
                    assertThat(oe.getStatus()).isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY);
                    assertThat(oe.getErrorCode()).isEqualTo("MONETARY_OVERFLOW");
                });
    }
}
