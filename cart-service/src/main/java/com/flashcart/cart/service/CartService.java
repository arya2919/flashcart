package com.flashcart.cart.service;

import com.flashcart.cart.api.dto.AddCartItemRequest;
import com.flashcart.cart.api.dto.CartItemResponse;
import com.flashcart.cart.api.dto.CartResponse;
import com.flashcart.cart.api.dto.UpdateCartItemRequest;
import com.flashcart.cart.api.error.CartException;
import com.flashcart.cart.catalog.CatalogProductCache;
import com.flashcart.cart.catalog.CatalogProductSnapshot;
import com.flashcart.cart.config.CartProperties;
import com.flashcart.cart.metrics.CartMetrics;
import com.flashcart.cart.repository.RedisCartRepository;
import com.flashcart.cart.repository.RedisCartRepository.IdempotencyRecord;
import com.flashcart.cart.repository.RedisCartRepository.ScriptResult;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;
import java.util.regex.Pattern;

@Service
public class CartService {

    private static final Pattern USER_ID_PATTERN = Pattern.compile("^[a-zA-Z0-9_-]{1,64}$");
    private static final int MAX_IDEMPOTENCY_KEY_LENGTH = 128;

    private final RedisCartRepository cartRepository;
    private final CatalogProductCache productCache;
    private final CartProperties properties;
    private final CartMetrics metrics;

    public CartService(
            RedisCartRepository cartRepository,
            CatalogProductCache productCache,
            CartProperties properties,
            CartMetrics metrics
    ) {
        this.cartRepository = cartRepository;
        this.productCache = productCache;
        this.properties = properties;
        this.metrics = metrics;
    }

    public CartResponse getCart(String rawUserId) {
        long startNanos = System.nanoTime();
        try {
            String userId = validateUserId(rawUserId);
            return buildEnrichedCart(userId);
        } finally {
            metrics.recordOperation("get_cart", System.nanoTime() - startNanos);
        }
    }

    public CartResponse addItem(String rawUserId, String rawIdempotencyKey, AddCartItemRequest request) {
        long startNanos = System.nanoTime();
        try {
            String userId = validateUserId(rawUserId);
            String idempotencyKey = validateIdempotencyKey(rawIdempotencyKey);
            if (request == null || request.productId() == null || request.quantity() == null) {
                throw new CartException(HttpStatus.BAD_REQUEST, "INVALID_PARAMETER", "productId and quantity are required");
            }
            int quantity = request.quantity();
            if (quantity < 1 || quantity > properties.maxQuantityPerItem()) {
                throw new CartException(
                        HttpStatus.BAD_REQUEST,
                        "QUANTITY_LIMIT_EXCEEDED",
                        "quantity must be between 1 and " + properties.maxQuantityPerItem()
                );
            }

            String fingerprint = computeFingerprint(request.productId(), quantity);

            // 1. Idempotency replay/conflict check PRECEDES catalog validation
            Optional<IdempotencyRecord> existing = cartRepository.findIdempotencyRecord(userId, idempotencyKey);
            if (existing.isPresent()) {
                if (existing.get().fingerprint().equals(fingerprint)) {
                    return buildEnrichedCart(userId);
                }
                throw new CartException(
                        HttpStatus.CONFLICT,
                        "IDEMPOTENCY_CONFLICT",
                        "Idempotency-Key was already used with a different request payload"
                );
            }

            // 2. Validate product exists and is ACTIVE (422 for unknown/inactive)
            ensureProductAvailable(request.productId());

            // 3. Atomic Lua script rechecks idempotency, limits, mutation, TTL, and writes idem record
            ScriptResult result = cartRepository.addItem(
                    userId, request.productId(), quantity, idempotencyKey, fingerprint
            );
            handleScriptOutcome(result);

            return buildEnrichedCart(userId);
        } finally {
            metrics.recordOperation("add_item", System.nanoTime() - startNanos);
        }
    }

    public CartResponse updateItem(String rawUserId, UUID productId, UpdateCartItemRequest request) {
        long startNanos = System.nanoTime();
        try {
            String userId = validateUserId(rawUserId);
            if (productId == null || request == null || request.quantity() == null) {
                throw new CartException(HttpStatus.BAD_REQUEST, "INVALID_PARAMETER", "productId and quantity are required");
            }
            int quantity = request.quantity();
            if (quantity < 0 || quantity > properties.maxQuantityPerItem()) {
                throw new CartException(
                        HttpStatus.BAD_REQUEST,
                        "QUANTITY_LIMIT_EXCEEDED",
                        "quantity must be between 0 and " + properties.maxQuantityPerItem()
                );
            }

            if (quantity > 0) {
                ensureProductAvailable(productId);
            }

            ScriptResult result = cartRepository.setItemQuantity(userId, productId, quantity);
            handleScriptOutcome(result);

            return buildEnrichedCart(userId);
        } finally {
            metrics.recordOperation("update_item", System.nanoTime() - startNanos);
        }
    }

    public CartResponse removeItem(String rawUserId, UUID productId) {
        long startNanos = System.nanoTime();
        try {
            String userId = validateUserId(rawUserId);
            if (productId == null) {
                throw new CartException(HttpStatus.BAD_REQUEST, "INVALID_PARAMETER", "productId is required");
            }
            ScriptResult result = cartRepository.removeItem(userId, productId);
            handleScriptOutcome(result);
            return buildEnrichedCart(userId);
        } finally {
            metrics.recordOperation("remove_item", System.nanoTime() - startNanos);
        }
    }

    public void clearCart(String rawUserId) {
        long startNanos = System.nanoTime();
        try {
            String userId = validateUserId(rawUserId);
            cartRepository.clearCart(userId);
        } finally {
            metrics.recordOperation("clear_cart", System.nanoTime() - startNanos);
        }
    }

    String validateUserId(String rawUserId) {
        if (rawUserId == null || rawUserId.isBlank()) {
            throw new CartException(HttpStatus.BAD_REQUEST, "INVALID_USER_ID", "X-User-Id header is required");
        }
        String trimmed = rawUserId.trim();
        if (!USER_ID_PATTERN.matcher(trimmed).matches()) {
            throw new CartException(
                    HttpStatus.BAD_REQUEST,
                    "INVALID_USER_ID",
                    "X-User-Id must be 1..64 characters matching [a-zA-Z0-9_-]"
            );
        }
        return trimmed;
    }

    String validateIdempotencyKey(String rawKey) {
        if (rawKey == null || rawKey.isBlank()) {
            throw new CartException(
                    HttpStatus.BAD_REQUEST,
                    "MISSING_IDEMPOTENCY_KEY",
                    "Idempotency-Key header is required for POST /cart/items"
            );
        }
        String trimmed = rawKey.trim();
        if (trimmed.length() > MAX_IDEMPOTENCY_KEY_LENGTH || trimmed.chars().anyMatch(Character::isWhitespace)) {
            throw new CartException(
                    HttpStatus.BAD_REQUEST,
                    "INVALID_IDEMPOTENCY_KEY",
                    "Idempotency-Key must be 1..128 non-whitespace characters"
            );
        }
        return trimmed;
    }

    static String computeFingerprint(UUID productId, int quantity) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest((productId + ":" + quantity).getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 unavailable", ex);
        }
    }

    private void ensureProductAvailable(UUID productId) {
        Optional<CatalogProductSnapshot> snapshot = productCache.getProductForMutation(productId);
        if (snapshot.isEmpty() || !snapshot.get().isActive()) {
            throw new CartException(
                    HttpStatus.UNPROCESSABLE_ENTITY,
                    "PRODUCT_UNAVAILABLE",
                    "Product is unknown or inactive: " + productId
            );
        }
    }

    private void handleScriptOutcome(ScriptResult result) {
        switch (result.status()) {
            case "APPLIED", "REPLAYED", "UPDATED", "REMOVED" -> {
                // Success
            }
            case "IDEMPOTENCY_CONFLICT" -> throw new CartException(
                    HttpStatus.CONFLICT,
                    "IDEMPOTENCY_CONFLICT",
                    "Idempotency-Key was already used with a different request payload"
            );
            case "MAX_ITEMS_EXCEEDED" -> throw new CartException(
                    HttpStatus.BAD_REQUEST,
                    "CART_LIMIT_EXCEEDED",
                    "Cart cannot contain more than " + properties.maxDistinctItems() + " distinct items"
            );
            case "MAX_QUANTITY_EXCEEDED" -> throw new CartException(
                    HttpStatus.BAD_REQUEST,
                    "QUANTITY_LIMIT_EXCEEDED",
                    "Item quantity cannot exceed " + properties.maxQuantityPerItem()
            );
            default -> throw new CartException(
                    HttpStatus.BAD_REQUEST,
                    "INVALID_PARAMETER",
                    "Cart mutation rejected: " + result.status()
            );
        }
    }

    private CartResponse buildEnrichedCart(String userId) {
        Map<UUID, Integer> rawItems = cartRepository.getCartItems(userId);
        if (rawItems.isEmpty()) {
            return new CartResponse(userId, List.of(), 0, 0, Map.of());
        }

        Map<UUID, CatalogProductCache.CachedProductResult> snapshots = productCache.getProductsForRead(rawItems.keySet());
        List<CartItemResponse> items = new ArrayList<>(rawItems.size());
        Map<String, Long> subtotalsByCurrency = new TreeMap<>();
        int totalQuantity = 0;
        boolean anyStale = false;

        List<Map.Entry<UUID, Integer>> sortedEntries = rawItems.entrySet().stream()
                .sorted(Comparator.comparing(e -> e.getKey().toString()))
                .toList();

        for (Map.Entry<UUID, Integer> entry : sortedEntries) {
            UUID productId = entry.getKey();
            int qty = entry.getValue();
            totalQuantity += qty;

            CatalogProductCache.CachedProductResult cached = snapshots.getOrDefault(
                    productId,
                    new CatalogProductCache.CachedProductResult(Optional.empty(), false)
            );
            Optional<CatalogProductSnapshot> snapOpt = cached.snapshot();
            if (snapOpt.isPresent() && snapOpt.get().isActive()) {
                CatalogProductSnapshot snap = snapOpt.get();
                long lineTotal = Math.multiplyExact(snap.priceCents(), (long) qty);
                subtotalsByCurrency.merge(snap.currency(), lineTotal, Math::addExact);
                if (cached.stale()) {
                    anyStale = true;
                }
                items.add(new CartItemResponse(
                        productId,
                        snap.sku(),
                        snap.name(),
                        snap.priceCents(),
                        snap.currency(),
                        qty,
                        lineTotal,
                        true,
                        cached.stale()
                ));
            } else {
                items.add(new CartItemResponse(
                        productId,
                        null,
                        null,
                        null,
                        null,
                        qty,
                        null,
                        false,
                        false
                ));
            }
        }

        return new CartResponse(userId, items, items.size(), totalQuantity, subtotalsByCurrency, anyStale);
    }
}
