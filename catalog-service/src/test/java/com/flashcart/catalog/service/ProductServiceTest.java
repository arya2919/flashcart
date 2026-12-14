package com.flashcart.catalog.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.flashcart.catalog.api.dto.CreateProductRequest;
import com.flashcart.catalog.api.dto.ProductResponse;
import com.flashcart.catalog.api.dto.UpdateProductRequest;
import com.flashcart.catalog.api.error.CatalogException;
import com.flashcart.catalog.domain.IdempotencyKeyEntity;
import com.flashcart.catalog.domain.IdempotencyKeyId;
import com.flashcart.catalog.domain.OutboxEventEntity;
import com.flashcart.catalog.domain.ProductEntity;
import com.flashcart.catalog.domain.ProductStatus;
import com.flashcart.catalog.outbox.OutboxMetrics;
import com.flashcart.catalog.outbox.OutboxService;
import com.flashcart.catalog.repository.CategoryRepository;
import com.flashcart.catalog.repository.IdempotencyKeyRepository;
import com.flashcart.catalog.repository.OutboxEventRepository;
import com.flashcart.catalog.repository.ProductRepository;
import com.flashcart.common.event.catalog.CatalogEventContract;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.HttpStatus;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ProductServiceTest {

    @Mock
    private ProductRepository productRepository;

    @Mock
    private CategoryRepository categoryRepository;

    @Mock
    private IdempotencyKeyRepository idempotencyKeyRepository;

    @Mock
    private OutboxEventRepository outboxEventRepository;

    private ProductService productService;

    @BeforeEach
    void setUp() {
        ObjectMapper objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
        IdempotencyService idempotencyService = new IdempotencyService(idempotencyKeyRepository, objectMapper);
        OutboxMetrics outboxMetrics = new OutboxMetrics(new SimpleMeterRegistry(), outboxEventRepository);
        OutboxService outboxService = new OutboxService(outboxEventRepository, objectMapper, outboxMetrics);
        productService = new ProductService(productRepository, categoryRepository, idempotencyService, outboxService);
    }

    @Test
    void createProductNormalizesSkuAndCurrencyAndPersists() {
        UUID categoryId = UUID.randomUUID();
        when(idempotencyKeyRepository.tryClaim(eq("key-1"), eq("CREATE_PRODUCT"), anyString())).thenReturn(1);
        when(categoryRepository.existsById(categoryId)).thenReturn(true);
        when(productRepository.saveAndFlush(any(ProductEntity.class))).thenAnswer(inv -> {
            ProductEntity entity = inv.getArgument(0);
            ReflectionTestUtils.setField(entity, "version", 0L);
            return entity;
        });

        CreateProductRequest req = new CreateProductRequest("  sku-101  ", "Mouse", "Wireless", 2500L, "usd", categoryId);
        IdempotencyResult<ProductResponse> result = productService.createProduct("key-1", req);

        assertThat(result.status()).isEqualTo(201);
        assertThat(result.replayed()).isFalse();
        assertThat(result.body().sku()).isEqualTo("SKU-101");
        assertThat(result.body().currency()).isEqualTo("USD");
        assertThat(result.location()).startsWith("/products/");
        verify(idempotencyKeyRepository).markCompleted(eq("key-1"), eq("CREATE_PRODUCT"), eq(201), anyString(), anyString());
        ArgumentCaptor<OutboxEventEntity> outboxCaptor = ArgumentCaptor.forClass(OutboxEventEntity.class);
        verify(outboxEventRepository).saveAndFlush(outboxCaptor.capture());
        assertThat(outboxCaptor.getValue().getEventType()).isEqualTo(CatalogEventContract.EVENT_PRODUCT_CREATED);
        assertThat(outboxCaptor.getValue().getAggregateId()).isEqualTo(result.body().id());
    }

    @Test
    void createProductRejectsInvalidSkuAndUnsupportedCurrency() {
        UUID categoryId = UUID.randomUUID();

        assertThatThrownBy(() -> productService.createProduct(
                "key-bad-sku",
                new CreateProductRequest("bad sku!", "Name", "", 100L, "USD", categoryId)
        ))
                .isInstanceOf(CatalogException.class)
                .extracting("status", "errorCode")
                .containsExactly(HttpStatus.BAD_REQUEST, "INVALID_SKU");

        assertThatThrownBy(() -> productService.createProduct(
                "key-bad-cur",
                new CreateProductRequest("SKU-102", "Name", "", 100L, "JPY", categoryId)
        ))
                .isInstanceOf(CatalogException.class)
                .extracting("status", "errorCode")
                .containsExactly(HttpStatus.BAD_REQUEST, "UNSUPPORTED_CURRENCY");
    }

    @Test
    void updateProductRejectsInactiveAndStaleVersion() {
        UUID productId = UUID.randomUUID();
        UUID categoryId = UUID.randomUUID();
        ProductEntity inactive = new ProductEntity(
                productId, "SKU-200", "Old", "", 1000L, "USD", categoryId, ProductStatus.INACTIVE, Instant.now()
        );
        ReflectionTestUtils.setField(inactive, "version", 1L);

        when(idempotencyKeyRepository.tryClaim(anyString(), eq("UPDATE_PRODUCT"), anyString())).thenReturn(1);
        when(productRepository.findById(productId)).thenReturn(Optional.of(inactive));

        UpdateProductRequest req = new UpdateProductRequest("SKU-200", "New", "", 1200L, "USD", categoryId, 1L);
        assertThatThrownBy(() -> productService.updateProduct("key-upd-1", productId, req))
                .isInstanceOf(CatalogException.class)
                .extracting("status", "errorCode")
                .containsExactly(HttpStatus.CONFLICT, "PRODUCT_INACTIVE");

        ProductEntity active = new ProductEntity(
                productId, "SKU-200", "Old", "", 1000L, "USD", categoryId, ProductStatus.ACTIVE, Instant.now()
        );
        ReflectionTestUtils.setField(active, "version", 2L);
        when(productRepository.findById(productId)).thenReturn(Optional.of(active));

        assertThatThrownBy(() -> productService.updateProduct("key-upd-2", productId, req))
                .isInstanceOf(CatalogException.class)
                .extracting("status", "errorCode")
                .containsExactly(HttpStatus.CONFLICT, "OPTIMISTIC_LOCK_CONFLICT");
    }

    @Test
    void softDeleteOfAlreadyInactiveProductReturns204WithoutMutating() {
        UUID productId = UUID.randomUUID();
        ProductEntity inactive = new ProductEntity(
                productId, "SKU-300", "Old", "", 1000L, "USD", UUID.randomUUID(), ProductStatus.INACTIVE, Instant.now()
        );

        when(idempotencyKeyRepository.tryClaim(eq("key-del-2"), eq("DELETE_PRODUCT"), anyString())).thenReturn(1);
        when(productRepository.findById(productId)).thenReturn(Optional.of(inactive));

        IdempotencyResult<Void> result = productService.softDeleteProduct("key-del-2", productId);

        assertThat(result.status()).isEqualTo(204);
        assertThat(result.body()).isNull();
        verify(productRepository, never()).saveAndFlush(any());
        verify(outboxEventRepository, never()).saveAndFlush(any());
        verify(idempotencyKeyRepository).markCompleted(eq("key-del-2"), eq("DELETE_PRODUCT"), eq(204), eq(null), eq(null));
    }

    @Test
    void noOpUpdateReturns200WithoutMutatingOrRecordingOutboxEvent() {
        UUID productId = UUID.randomUUID();
        UUID categoryId = UUID.randomUUID();
        ProductEntity existing = new ProductEntity(
                productId, "SKU-500", "Keyboard", "Tactile", 9900L, "USD", categoryId, ProductStatus.ACTIVE, Instant.now()
        );
        ReflectionTestUtils.setField(existing, "version", 2L);

        when(idempotencyKeyRepository.tryClaim(eq("key-noop"), eq("UPDATE_PRODUCT"), anyString())).thenReturn(1);
        when(productRepository.findById(productId)).thenReturn(Optional.of(existing));
        when(categoryRepository.existsById(categoryId)).thenReturn(true);

        UpdateProductRequest noOpReq = new UpdateProductRequest(
                "  sku-500  ", "  Keyboard  ", "Tactile", 9900L, "usd", categoryId, 2L
        );
        IdempotencyResult<ProductResponse> result = productService.updateProduct("key-noop", productId, noOpReq);

        assertThat(result.status()).isEqualTo(200);
        assertThat(result.body().version()).isEqualTo(2L);
        verify(productRepository, never()).saveAndFlush(any());
        verify(outboxEventRepository, never()).saveAndFlush(any());
        verify(idempotencyKeyRepository).markCompleted(eq("key-noop"), eq("UPDATE_PRODUCT"), eq(200), eq(null), anyString());
    }

    @Test
    void idempotencyConflictThrows409WhenSameKeyReusedWithDifferentPayload() {
        IdempotencyKeyEntity existing = org.mockito.Mockito.mock(IdempotencyKeyEntity.class);
        when(existing.getRequestHash()).thenReturn("0".repeat(64));

        when(idempotencyKeyRepository.tryClaim(eq("key-dup"), eq("CREATE_PRODUCT"), anyString())).thenReturn(0);
        when(idempotencyKeyRepository.findById(new IdempotencyKeyId("key-dup", "CREATE_PRODUCT")))
                .thenReturn(Optional.of(existing));

        CreateProductRequest req = new CreateProductRequest("SKU-400", "Name", "", 100L, "USD", UUID.randomUUID());
        assertThatThrownBy(() -> productService.createProduct("key-dup", req))
                .isInstanceOf(CatalogException.class)
                .extracting("status", "errorCode")
                .containsExactly(HttpStatus.CONFLICT, "IDEMPOTENCY_CONFLICT");

        verify(productRepository, never()).saveAndFlush(any());
    }

    @Test
    void listActiveProductsRejectsInvalidPaginationAndSort() {
        assertThatThrownBy(() -> productService.listActiveProducts(null, -1, 20, null))
                .isInstanceOf(CatalogException.class)
                .extracting("status", "errorCode")
                .containsExactly(HttpStatus.BAD_REQUEST, "INVALID_PARAMETER");

        assertThatThrownBy(() -> productService.listActiveProducts(null, 0, 101, null))
                .isInstanceOf(CatalogException.class)
                .extracting("status", "errorCode")
                .containsExactly(HttpStatus.BAD_REQUEST, "INVALID_PARAMETER");

        assertThatThrownBy(() -> productService.listActiveProducts(null, 0, 20, "unknownField,asc"))
                .isInstanceOf(CatalogException.class)
                .extracting("status", "errorCode")
                .containsExactly(HttpStatus.BAD_REQUEST, "INVALID_PARAMETER");

        assertThatThrownBy(() -> productService.listActiveProducts(null, 0, 20, "priceCents,sideways"))
                .isInstanceOf(CatalogException.class)
                .extracting("status", "errorCode")
                .containsExactly(HttpStatus.BAD_REQUEST, "INVALID_PARAMETER");
    }
}
