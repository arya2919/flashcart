package com.flashcart.cart.catalog;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.cart.api.error.CartException;
import com.flashcart.cart.config.CartProperties;
import com.flashcart.cart.metrics.CartMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;

@Component
public class CatalogProductCache {

    private static final Logger log = LoggerFactory.getLogger(CatalogProductCache.class);
    private static final String PRODUCT_CACHE_PREFIX = "cart:product:";
    private static final String PRODUCT_LKG_PREFIX = "cart:product:lkg:";
    public static final String NEGATIVE_SENTINEL = "__NOT_FOUND__";

    public record CachedProductResult(Optional<CatalogProductSnapshot> snapshot, boolean stale) {
    }

    private final StringRedisTemplate redisTemplate;
    private final CatalogClient catalogClient;
    private final ObjectMapper objectMapper;
    private final CartProperties properties;
    private final CartMetrics metrics;
    private final ConcurrentHashMap<UUID, CompletableFuture<Optional<CatalogProductSnapshot>>> inFlightFetches =
            new ConcurrentHashMap<>();

    public CatalogProductCache(
            StringRedisTemplate redisTemplate,
            CatalogClient catalogClient,
            ObjectMapper objectMapper,
            CartProperties properties,
            CartMetrics metrics
    ) {
        this.redisTemplate = redisTemplate;
        this.catalogClient = catalogClient;
        this.objectMapper = objectMapper;
        this.properties = properties;
        this.metrics = metrics;
    }

    public static String cacheKey(UUID productId) {
        return PRODUCT_CACHE_PREFIX + productId;
    }

    public static String lkgKey(UUID productId) {
        return PRODUCT_LKG_PREFIX + productId;
    }

    public Optional<CatalogProductSnapshot> getProduct(UUID productId) {
        Map<UUID, Optional<CatalogProductSnapshot>> result = getProducts(List.of(productId));
        return result.getOrDefault(productId, Optional.empty());
    }

    /**
     * Authoritative mutation lookup (POST/PUT): uses positive cache hits, but bypasses negative 404
     * sentinels so newly created or reactivated products are never falsely rejected with 422.
     */
    public Optional<CatalogProductSnapshot> getProductForMutation(UUID productId) {
        List<String> cachedValues = batchReadCache(List.of(cacheKey(productId)));
        String raw = (cachedValues != null && !cachedValues.isEmpty()) ? cachedValues.getFirst() : null;
        if (raw != null && !raw.isBlank() && !NEGATIVE_SENTINEL.equals(raw)) {
            CatalogProductSnapshot parsed = deserializeOrNull(productId, raw);
            if (parsed != null) {
                metrics.recordCacheOutcome("hit");
                return Optional.of(parsed);
            }
        }
        return fetchWithSingleFlight(productId);
    }

    public Map<UUID, Optional<CatalogProductSnapshot>> getProducts(Collection<UUID> productIds) {
        if (productIds == null || productIds.isEmpty()) {
            return Map.of();
        }

        List<UUID> distinctIds = productIds.stream().distinct().toList();
        List<String> keys = distinctIds.stream().map(CatalogProductCache::cacheKey).toList();
        Map<UUID, Optional<CatalogProductSnapshot>> resolved = new LinkedHashMap<>(distinctIds.size());
        List<UUID> misses = new ArrayList<>();

        List<String> cachedValues = batchReadCache(keys);
        for (int i = 0; i < distinctIds.size(); i++) {
            UUID id = distinctIds.get(i);
            String rawJson = (cachedValues != null && i < cachedValues.size()) ? cachedValues.get(i) : null;
            if (NEGATIVE_SENTINEL.equals(rawJson)) {
                metrics.recordCacheOutcome("negative_hit");
                resolved.put(id, Optional.empty());
                continue;
            }
            if (rawJson != null && !rawJson.isBlank()) {
                CatalogProductSnapshot parsed = deserializeOrNull(id, rawJson);
                if (parsed != null) {
                    metrics.recordCacheOutcome("hit");
                    resolved.put(id, Optional.of(parsed));
                    continue;
                }
            }
            misses.add(id);
        }

        for (UUID missedId : misses) {
            Optional<CatalogProductSnapshot> fetched = fetchWithSingleFlight(missedId);
            resolved.put(missedId, fetched);
        }

        return resolved;
    }

    /**
     * Read-only cart view lookup with bounded last-known-good (LKG) stale fallback.
     * NEVER used by authoritative mutations (POST/PUT) or checkout validation.
     */
    public Map<UUID, CachedProductResult> getProductsForRead(Collection<UUID> productIds) {
        if (productIds == null || productIds.isEmpty()) {
            return Map.of();
        }

        List<UUID> distinctIds = productIds.stream().distinct().toList();
        List<String> keys = distinctIds.stream().map(CatalogProductCache::cacheKey).toList();
        Map<UUID, CachedProductResult> resolved = new LinkedHashMap<>(distinctIds.size());
        List<UUID> misses = new ArrayList<>();

        List<String> cachedValues = batchReadCache(keys);
        for (int i = 0; i < distinctIds.size(); i++) {
            UUID id = distinctIds.get(i);
            String rawJson = (cachedValues != null && i < cachedValues.size()) ? cachedValues.get(i) : null;
            if (NEGATIVE_SENTINEL.equals(rawJson)) {
                metrics.recordCacheOutcome("negative_hit");
                resolved.put(id, new CachedProductResult(Optional.empty(), false));
                continue;
            }
            if (rawJson != null && !rawJson.isBlank()) {
                CatalogProductSnapshot parsed = deserializeOrNull(id, rawJson);
                if (parsed != null) {
                    metrics.recordCacheOutcome("hit");
                    resolved.put(id, new CachedProductResult(Optional.of(parsed), false));
                    continue;
                }
            }
            misses.add(id);
        }

        for (UUID missedId : misses) {
            try {
                Optional<CatalogProductSnapshot> fetched = fetchWithSingleFlight(missedId);
                resolved.put(missedId, new CachedProductResult(fetched, false));
            } catch (CartException ex) {
                Optional<CatalogProductSnapshot> lkg = readLkgGracefully(missedId);
                if (lkg.isPresent()) {
                    metrics.recordCacheOutcome("stale_fallback");
                    log.warn("Serving bounded stale LKG snapshot for productId={} on GET /cart due to: {}", missedId, ex.getMessage());
                    resolved.put(missedId, new CachedProductResult(lkg, true));
                } else {
                    throw ex;
                }
            }
        }

        return resolved;
    }

    int inFlightCount() {
        return inFlightFetches.size();
    }

    private Optional<CatalogProductSnapshot> fetchWithSingleFlight(UUID productId) {
        CompletableFuture<Optional<CatalogProductSnapshot>> newFuture = new CompletableFuture<>();
        CompletableFuture<Optional<CatalogProductSnapshot>> existing = inFlightFetches.putIfAbsent(productId, newFuture);

        if (existing != null) {
            return joinFuture(existing);
        }

        try {
            Optional<CatalogProductSnapshot> fetched = catalogClient.fetchActiveProduct(productId);
            if (fetched.isPresent()) {
                metrics.recordCacheOutcome("miss");
                writeCacheGracefully(productId, fetched.get());
            } else {
                metrics.recordCacheOutcome("not_found");
                writeNegativeCacheGracefully(productId);
            }
            newFuture.complete(fetched);
            return fetched;
        } catch (RuntimeException ex) {
            metrics.recordCacheOutcome("error");
            newFuture.completeExceptionally(ex);
            throw ex;
        } catch (Throwable t) {
            metrics.recordCacheOutcome("error");
            newFuture.completeExceptionally(t);
            throw t;
        } finally {
            inFlightFetches.remove(productId, newFuture);
        }
    }

    private Optional<CatalogProductSnapshot> joinFuture(CompletableFuture<Optional<CatalogProductSnapshot>> future) {
        try {
            return future.join();
        } catch (CompletionException ex) {
            Throwable cause = ex.getCause();
            if (cause instanceof CartException cartEx) {
                throw cartEx;
            }
            if (cause instanceof RuntimeException runtimeEx) {
                throw runtimeEx;
            }
            throw new CartException(
                    HttpStatus.SERVICE_UNAVAILABLE,
                    "CATALOG_UNAVAILABLE",
                    "Catalog service lookup failed",
                    cause
            );
        }
    }

    private List<String> batchReadCache(List<String> keys) {
        try {
            return redisTemplate.opsForValue().multiGet(keys);
        } catch (DataAccessException ex) {
            log.warn("Redis MGET failed for product cache keys={}; falling back to catalog-service: {}", keys.size(), ex.getMessage());
            return null;
        }
    }

    private void writeCacheGracefully(UUID productId, CatalogProductSnapshot snapshot) {
        try {
            String json = objectMapper.writeValueAsString(snapshot);
            long ttlSeconds = properties.productCacheTtlSeconds();
            long jitterMax = properties.productCacheJitterSeconds();
            if (jitterMax > 0L) {
                ttlSeconds += ThreadLocalRandom.current().nextLong(jitterMax + 1L);
            }
            redisTemplate.opsForValue().set(cacheKey(productId), json, Duration.ofSeconds(ttlSeconds));
            redisTemplate.opsForValue().set(
                    lkgKey(productId),
                    json,
                    Duration.ofSeconds(properties.resilience().lkgTtlSeconds())
            );
        } catch (JsonProcessingException | DataAccessException ex) {
            log.warn("Failed to populate product cache for productId={}; continuing gracefully: {}", productId, ex.getMessage());
        }
    }

    private void writeNegativeCacheGracefully(UUID productId) {
        try {
            redisTemplate.opsForValue().set(
                    cacheKey(productId),
                    NEGATIVE_SENTINEL,
                    Duration.ofSeconds(properties.productCacheNegativeTtlSeconds())
            );
            redisTemplate.delete(lkgKey(productId));
        } catch (DataAccessException ex) {
            log.warn("Failed to populate negative product cache for productId={}; continuing gracefully: {}", productId, ex.getMessage());
        }
    }

    private Optional<CatalogProductSnapshot> readLkgGracefully(UUID productId) {
        try {
            String raw = redisTemplate.opsForValue().get(lkgKey(productId));
            if (raw == null || raw.isBlank() || NEGATIVE_SENTINEL.equals(raw)) {
                return Optional.empty();
            }
            return Optional.ofNullable(deserializeOrNull(productId, raw));
        } catch (DataAccessException ex) {
            log.warn("Failed to read LKG snapshot for productId={}: {}", productId, ex.getMessage());
            return Optional.empty();
        }
    }

    private CatalogProductSnapshot deserializeOrNull(UUID productId, String rawJson) {
        try {
            return objectMapper.readValue(rawJson, CatalogProductSnapshot.class);
        } catch (JsonProcessingException ex) {
            log.warn("Corrupt cached product JSON for productId={}; treating as cache miss", productId, ex);
            return null;
        }
    }
}
