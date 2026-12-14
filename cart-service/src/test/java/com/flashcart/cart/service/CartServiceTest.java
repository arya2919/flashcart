package com.flashcart.cart.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.flashcart.cart.api.dto.AddCartItemRequest;
import com.flashcart.cart.api.dto.CartResponse;
import com.flashcart.cart.api.dto.UpdateCartItemRequest;
import com.flashcart.cart.api.error.CartException;
import com.flashcart.cart.catalog.CatalogClient;
import com.flashcart.cart.catalog.CatalogProductCache;
import com.flashcart.cart.catalog.CatalogProductSnapshot;
import com.flashcart.cart.config.CartProperties;
import com.flashcart.cart.metrics.CartMetrics;
import com.flashcart.cart.repository.RedisCartRepository;
import com.flashcart.cart.repository.RedisCartRepository.IdempotencyRecord;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.http.HttpStatus;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CartServiceTest {

    private RedisCartRepository cartRepository;
    private CatalogProductCache productCache;
    private CartProperties properties;
    private CartMetrics metrics;
    private CartService cartService;

    @BeforeEach
    void setUp() {
        cartRepository = mock(RedisCartRepository.class);
        productCache = mock(CatalogProductCache.class);
        properties = new CartProperties(604800L, 86400L, 50, 99, 60L, 10L, 0L, null, null);
        metrics = new CartMetrics(new SimpleMeterRegistry());
        cartService = new CartService(cartRepository, productCache, properties, metrics);
    }

    @Test
    void validatesUserIdAndIdempotencyKeyHeaders() {
        assertThatThrownBy(() -> cartService.getCart("  "))
                .isInstanceOf(CartException.class)
                .satisfies(ex -> assertThat(((CartException) ex).getStatus()).isEqualTo(HttpStatus.BAD_REQUEST));

        assertThatThrownBy(() -> cartService.getCart("user:injection*"))
                .isInstanceOf(CartException.class)
                .satisfies(ex -> assertThat(((CartException) ex).getErrorCode()).isEqualTo("INVALID_USER_ID"));

        assertThatThrownBy(() -> cartService.addItem("user-1", "  ", new AddCartItemRequest(UUID.randomUUID(), 1)))
                .isInstanceOf(CartException.class)
                .satisfies(ex -> assertThat(((CartException) ex).getErrorCode()).isEqualTo("MISSING_IDEMPOTENCY_KEY"));
    }

    @Test
    void idempotencyReplayPrecedesCatalogValidationOnPost() {
        UUID productId = UUID.randomUUID();
        String fingerprint = CartService.computeFingerprint(productId, 2);

        when(cartRepository.findIdempotencyRecord("user-1", "idem-1"))
                .thenReturn(Optional.of(new IdempotencyRecord(fingerprint, 2)));
        when(cartRepository.getCartItems("user-1")).thenReturn(Map.of());

        CartResponse response = cartService.addItem("user-1", "idem-1", new AddCartItemRequest(productId, 2));

        assertThat(response.userId()).isEqualTo("user-1");
        verify(productCache, never()).getProductForMutation(productId);
        verify(productCache, never()).getProduct(productId);
        verify(cartRepository, never()).addItem("user-1", productId, 2, "idem-1", fingerprint);
    }

    @Test
    void rejectsIdempotencyConflictAndUnavailableProductWith409And422() {
        UUID productId = UUID.randomUUID();
        when(cartRepository.findIdempotencyRecord("user-1", "idem-conflict"))
                .thenReturn(Optional.of(new IdempotencyRecord("different-fingerprint", 1)));

        assertThatThrownBy(() -> cartService.addItem("user-1", "idem-conflict", new AddCartItemRequest(productId, 3)))
                .isInstanceOf(CartException.class)
                .satisfies(ex -> {
                    CartException ce = (CartException) ex;
                    assertThat(ce.getStatus()).isEqualTo(HttpStatus.CONFLICT);
                    assertThat(ce.getErrorCode()).isEqualTo("IDEMPOTENCY_CONFLICT");
                });

        when(cartRepository.findIdempotencyRecord("user-1", "idem-missing")).thenReturn(Optional.empty());
        when(productCache.getProductForMutation(productId)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> cartService.addItem("user-1", "idem-missing", new AddCartItemRequest(productId, 1)))
                .isInstanceOf(CartException.class)
                .satisfies(ex -> {
                    CartException ce = (CartException) ex;
                    assertThat(ce.getStatus()).isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY);
                    assertThat(ce.getErrorCode()).isEqualTo("PRODUCT_UNAVAILABLE");
                });

        assertThatThrownBy(() -> cartService.updateItem("user-1", productId, new UpdateCartItemRequest(2)))
                .isInstanceOf(CartException.class)
                .satisfies(ex -> assertThat(((CartException) ex).getStatus()).isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY));
    }

    @Test
    void groupsSubtotalsByCurrencyAndExcludesUnavailableItems() {
        UUID usdId = UUID.fromString("00000000-0000-4000-8000-000000000001");
        UUID eurId = UUID.fromString("00000000-0000-4000-8000-000000000002");
        UUID missingId = UUID.fromString("00000000-0000-4000-8000-000000000003");
        Instant now = Instant.now();

        when(cartRepository.getCartItems("user-1")).thenReturn(Map.of(usdId, 2, eurId, 3, missingId, 1));
        when(productCache.getProductsForRead(Map.of(usdId, 2, eurId, 3, missingId, 1).keySet())).thenReturn(Map.of(
                usdId, new CatalogProductCache.CachedProductResult(
                        Optional.of(new CatalogProductSnapshot(usdId, "USD-1", "US Item", "d", 1500L, "USD", UUID.randomUUID(), "ACTIVE", 0L, now, now)), false),
                eurId, new CatalogProductCache.CachedProductResult(
                        Optional.of(new CatalogProductSnapshot(eurId, "EUR-1", "EU Item", "d", 2000L, "EUR", UUID.randomUUID(), "ACTIVE", 0L, now, now)), false),
                missingId, new CatalogProductCache.CachedProductResult(Optional.empty(), false)
        ));

        CartResponse response = cartService.getCart("user-1");

        assertThat(response.itemCount()).isEqualTo(3);
        assertThat(response.totalQuantity()).isEqualTo(6);
        assertThat(response.subtotalsByCurrency()).containsExactlyInAnyOrderEntriesOf(Map.of("USD", 3000L, "EUR", 6000L));
        assertThat(response.items().get(2).available()).isFalse();
        assertThat(response.items().get(2).unitPriceCents()).isNull();
    }

    @Test
    @SuppressWarnings("unchecked")
    void cleansUpSingleFlightEntriesOnCatalogFailureAndMapsRedisOutageTo503() {
        StringRedisTemplate redisTemplate = mock(StringRedisTemplate.class);
        ValueOperations<String, String> valueOps = mock(ValueOperations.class);
        when(redisTemplate.opsForValue()).thenReturn(valueOps);
        when(valueOps.multiGet(anyList())).thenReturn(List.of());

        CatalogClient failingCatalog = mock(CatalogClient.class);
        UUID productId = UUID.randomUUID();
        when(failingCatalog.fetchActiveProduct(productId)).thenThrow(
                new CartException(HttpStatus.SERVICE_UNAVAILABLE, "CATALOG_UNAVAILABLE", "Catalog down")
        );

        ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
        CatalogProductCache cache = new CatalogProductCache(redisTemplate, failingCatalog, mapper, properties, metrics);

        assertThatThrownBy(() -> cache.getProduct(productId))
                .isInstanceOf(CartException.class)
                .satisfies(ex -> assertThat(((CartException) ex).getStatus()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE));

        // Verify single-flight map is empty after failure (no leaked or poisoned future)
        assertThat(cache.getProducts(List.of())).isEmpty();
        assertThat(metrics.computeHitRatio()).isEqualTo(0.0);

        // Verify mutually exclusive cache outcome hit-ratio math (errors excluded from denominator)
        CartMetrics ratioMetrics = new CartMetrics(new SimpleMeterRegistry());
        ratioMetrics.recordCacheOutcome("miss");         // 0 / 1
        ratioMetrics.recordCacheOutcome("hit");          // 1 / 2
        ratioMetrics.recordCacheOutcome("not_found");    // 1 / 3
        ratioMetrics.recordCacheOutcome("negative_hit"); // 2 / 4 = 0.5
        ratioMetrics.recordCacheOutcome("error");        // excluded -> still 2 / 4 = 0.5
        assertThat(ratioMetrics.computeHitRatio()).isEqualTo(0.5);

        // Verify Redis outage maps to 503 CART_UNAVAILABLE
        StringRedisTemplate brokenRedis = mock(StringRedisTemplate.class);
        when(brokenRedis.opsForHash()).thenThrow(new QueryTimeoutException("Redis down"));
        RedisCartRepository repo = new RedisCartRepository(brokenRedis, null, null, null, properties);
        assertThatThrownBy(() -> repo.getCartItems("user-1"))
                .isInstanceOf(CartException.class)
                .satisfies(ex -> {
                    CartException ce = (CartException) ex;
                    assertThat(ce.getStatus()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
                    assertThat(ce.getErrorCode()).isEqualTo("CART_UNAVAILABLE");
                });
    }
}
