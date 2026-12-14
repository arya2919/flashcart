package com.flashcart.cart.repository;

import com.flashcart.cart.api.error.CartException;
import com.flashcart.cart.config.CartProperties;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Repository;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

@Repository
public class RedisCartRepository {

    private final StringRedisTemplate redisTemplate;
    @SuppressWarnings("rawtypes")
    private final DefaultRedisScript<List> cartAddItemScript;
    @SuppressWarnings("rawtypes")
    private final DefaultRedisScript<List> cartSetItemScript;
    @SuppressWarnings("rawtypes")
    private final DefaultRedisScript<List> cartRemoveItemScript;
    private final CartProperties properties;

    public RedisCartRepository(
            StringRedisTemplate redisTemplate,
            @SuppressWarnings("rawtypes") DefaultRedisScript<List> cartAddItemScript,
            @SuppressWarnings("rawtypes") DefaultRedisScript<List> cartSetItemScript,
            @SuppressWarnings("rawtypes") DefaultRedisScript<List> cartRemoveItemScript,
            CartProperties properties
    ) {
        this.redisTemplate = redisTemplate;
        this.cartAddItemScript = cartAddItemScript;
        this.cartSetItemScript = cartSetItemScript;
        this.cartRemoveItemScript = cartRemoveItemScript;
        this.properties = properties;
    }

    public static String cartKey(String userId) {
        return "cart:{" + userId + "}";
    }

    public static String idempotencyKey(String userId, String idempotencyKey) {
        return "cart:idem:{" + userId + "}:" + idempotencyKey;
    }

    public Optional<IdempotencyRecord> findIdempotencyRecord(String userId, String idemKey) {
        try {
            String raw = redisTemplate.opsForValue().get(idempotencyKey(userId, idemKey));
            if (raw == null || raw.isBlank()) {
                return Optional.empty();
            }
            int sep = raw.indexOf('|');
            if (sep <= 0) {
                return Optional.of(new IdempotencyRecord(raw, 0));
            }
            String fingerprint = raw.substring(0, sep);
            int quantity = Integer.parseInt(raw.substring(sep + 1));
            return Optional.of(new IdempotencyRecord(fingerprint, quantity));
        } catch (DataAccessException ex) {
            throw cartUnavailable("Failed to check cart idempotency state", ex);
        } catch (NumberFormatException ex) {
            return Optional.empty();
        }
    }

    public ScriptResult addItem(
            String userId,
            UUID productId,
            int delta,
            String idemKey,
            String fingerprint
    ) {
        try {
            List<?> raw = redisTemplate.execute(
                    cartAddItemScript,
                    List.of(cartKey(userId), idempotencyKey(userId, idemKey)),
                    productId.toString(),
                    String.valueOf(delta),
                    String.valueOf(properties.maxDistinctItems()),
                    String.valueOf(properties.maxQuantityPerItem()),
                    String.valueOf(properties.ttlSeconds()),
                    fingerprint,
                    String.valueOf(properties.idempotencyTtlSeconds())
            );
            return parseScriptResult(raw);
        } catch (DataAccessException ex) {
            throw cartUnavailable("Failed to add item to cart", ex);
        }
    }

    public ScriptResult setItemQuantity(String userId, UUID productId, int quantity) {
        try {
            List<?> raw = redisTemplate.execute(
                    cartSetItemScript,
                    List.of(cartKey(userId)),
                    productId.toString(),
                    String.valueOf(quantity),
                    String.valueOf(properties.maxDistinctItems()),
                    String.valueOf(properties.maxQuantityPerItem()),
                    String.valueOf(properties.ttlSeconds())
            );
            return parseScriptResult(raw);
        } catch (DataAccessException ex) {
            throw cartUnavailable("Failed to update cart item", ex);
        }
    }

    public ScriptResult removeItem(String userId, UUID productId) {
        try {
            List<?> raw = redisTemplate.execute(
                    cartRemoveItemScript,
                    List.of(cartKey(userId)),
                    productId.toString(),
                    String.valueOf(properties.ttlSeconds())
            );
            return parseScriptResult(raw);
        } catch (DataAccessException ex) {
            throw cartUnavailable("Failed to remove item from cart", ex);
        }
    }

    public Map<UUID, Integer> getCartItems(String userId) {
        try {
            Map<Object, Object> entries = redisTemplate.opsForHash().entries(cartKey(userId));
            if (entries.isEmpty()) {
                return Map.of();
            }
            Map<UUID, Integer> items = new LinkedHashMap<>(entries.size());
            for (Map.Entry<Object, Object> entry : entries.entrySet()) {
                UUID productId = UUID.fromString(entry.getKey().toString());
                int quantity = Integer.parseInt(entry.getValue().toString());
                if (quantity > 0) {
                    items.put(productId, quantity);
                }
            }
            return items;
        } catch (DataAccessException ex) {
            throw cartUnavailable("Failed to read cart from Redis", ex);
        }
    }

    public void clearCart(String userId) {
        try {
            redisTemplate.delete(cartKey(userId));
        } catch (DataAccessException ex) {
            throw cartUnavailable("Failed to clear cart in Redis", ex);
        }
    }

    private ScriptResult parseScriptResult(List<?> raw) {
        if (raw == null || raw.isEmpty()) {
            throw new CartException(
                    HttpStatus.SERVICE_UNAVAILABLE,
                    "CART_UNAVAILABLE",
                    "Unexpected empty response from Redis cart script"
            );
        }
        String code = String.valueOf(raw.getFirst());
        int value = raw.size() > 1 ? Integer.parseInt(String.valueOf(raw.get(1))) : 0;
        return new ScriptResult(code, value);
    }

    private CartException cartUnavailable(String message, Throwable cause) {
        return new CartException(HttpStatus.SERVICE_UNAVAILABLE, "CART_UNAVAILABLE", message, cause);
    }

    public record IdempotencyRecord(String fingerprint, int resultingQuantity) {
    }

    public record ScriptResult(String status, int value) {
    }
}
