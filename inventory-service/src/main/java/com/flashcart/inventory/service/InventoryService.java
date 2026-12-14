package com.flashcart.inventory.service;

import com.flashcart.inventory.api.dto.ReservationItemResponse;
import com.flashcart.inventory.api.dto.ReservationOrderResponse;
import com.flashcart.inventory.api.dto.ReserveItemRequest;
import com.flashcart.inventory.api.dto.ReserveRequest;
import com.flashcart.inventory.api.dto.StockItemResponse;
import com.flashcart.inventory.api.error.InventoryException;
import com.flashcart.inventory.config.InventoryProperties;
import com.flashcart.inventory.domain.ReservationStatus;
import com.flashcart.inventory.metrics.InventoryMetrics;
import com.flashcart.inventory.repository.InventoryJdbcRepository;
import com.flashcart.inventory.repository.InventoryJdbcRepository.ReservationOrderRecord;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.UUID;

@Service
public class InventoryService {

    private static final int MAX_IDEMPOTENCY_KEY_LENGTH = 128;
    private static final int MAX_SKU_LENGTH = 64;

    private final InventoryJdbcRepository repository;
    private final InventoryProperties properties;
    private final InventoryMetrics metrics;
    private final Clock clock;

    public InventoryService(
            InventoryJdbcRepository repository,
            InventoryProperties properties,
            InventoryMetrics metrics,
            Clock clock
    ) {
        this.repository = repository;
        this.properties = properties;
        this.metrics = metrics;
        this.clock = clock;
    }

    @Transactional
    public ReserveOutcome reserve(ReserveRequest request, String rawIdempotencyKey) {
        return reserveInCurrentTransaction(request, rawIdempotencyKey);
    }

    public ReserveOutcome reserveInCurrentTransaction(ReserveRequest request, String rawIdempotencyKey) {
        long startNanos = System.nanoTime();
        String outcome = "error";
        try {
            if (request == null || request.orderId() == null) {
                throw new InventoryException(HttpStatus.BAD_REQUEST, "INVALID_PARAMETER", "orderId is required");
            }
            String idempotencyKey = validateIdempotencyKey(rawIdempotencyKey);
            List<CanonicalItem> sortedItems = canonicalizeItems(request.items());
            String fingerprint = computeFingerprint(request.orderId(), sortedItems);
            Instant now = Instant.now(clock);

            boolean claimed = repository.claimReservationOrder(request.orderId(), idempotencyKey, fingerprint, now);
            if (!claimed) {
                List<ReservationOrderRecord> conflicts =
                        repository.findConflictingOrderClaims(request.orderId(), idempotencyKey);
                boolean exactMatch = conflicts.size() == 1
                        && conflicts.getFirst().orderId().equals(request.orderId())
                        && conflicts.getFirst().idempotencyKey().equals(idempotencyKey)
                        && conflicts.getFirst().requestFingerprint().equals(fingerprint);
                if (exactMatch) {
                    List<ReservationItemResponse> existing = repository.findOrderReservations(request.orderId());
                    outcome = "replayed";
                    return new ReserveOutcome(toOrderResponse(request.orderId(), existing), true);
                }
                outcome = "conflict";
                throw new InventoryException(
                        HttpStatus.CONFLICT,
                        "IDEMPOTENCY_CONFLICT",
                        "Order or Idempotency-Key was already used with a different reservation payload"
                );
            }

            Instant expiresAt = now.plus(properties.reservationTtlMinutes(), ChronoUnit.MINUTES);
            List<ReservationItemResponse> createdItems = new ArrayList<>(sortedItems.size());

            // Deterministic sku ASC order prevents AB/BA deadlocks across concurrent multi-item orders.
            // Any failure throws InventoryException and rolls back the entire transaction.
            for (CanonicalItem item : sortedItems) {
                int updated = repository.conditionalReserveStock(item.sku(), item.quantity(), now);
                if (updated == 0) {
                    if (!repository.stockExists(item.sku())) {
                        outcome = "not_found";
                        throw new InventoryException(
                                HttpStatus.NOT_FOUND,
                                "SKU_NOT_FOUND",
                                "Unknown SKU: " + item.sku(),
                                item.sku()
                        );
                    }
                    outcome = "insufficient_stock";
                    throw new InventoryException(
                            HttpStatus.CONFLICT,
                            "OUT_OF_STOCK",
                            "Insufficient available stock for SKU: " + item.sku(),
                            item.sku()
                    );
                }

                UUID reservationId = UUID.randomUUID();
                repository.insertReservation(
                        reservationId,
                        request.orderId(),
                        item.sku(),
                        item.quantity(),
                        ReservationStatus.HELD,
                        expiresAt,
                        now
                );
                createdItems.add(new ReservationItemResponse(
                        reservationId,
                        request.orderId(),
                        item.sku(),
                        item.quantity(),
                        ReservationStatus.HELD,
                        expiresAt,
                        now,
                        now
                ));
            }

            outcome = "success";
            return new ReserveOutcome(
                    new ReservationOrderResponse(request.orderId(), ReservationStatus.HELD, createdItems),
                    false
            );
        } finally {
            metrics.recordReservationOutcome("reserve", outcome, System.nanoTime() - startNanos);
        }
    }

    @Transactional
    public ReservationOrderResponse confirm(UUID orderId) {
        return confirmInCurrentTransaction(orderId);
    }

    public ReservationOrderResponse confirmInCurrentTransaction(UUID orderId) {
        long startNanos = System.nanoTime();
        String outcome = "error";
        try {
            if (orderId == null) {
                throw new InventoryException(HttpStatus.BAD_REQUEST, "INVALID_PARAMETER", "orderId is required");
            }

            List<ReservationItemResponse> locked = repository.lockOrderReservationsForUpdate(orderId);
            if (locked.isEmpty()) {
                outcome = "not_found";
                throw new InventoryException(
                        HttpStatus.NOT_FOUND,
                        "RESERVATION_NOT_FOUND",
                        "No reservations found for orderId: " + orderId
                );
            }

            boolean allConfirmed = locked.stream().allMatch(r -> r.status() == ReservationStatus.CONFIRMED);
            if (allConfirmed) {
                outcome = "replayed";
                return new ReservationOrderResponse(orderId, ReservationStatus.CONFIRMED, locked);
            }

            Instant now = Instant.now(clock);
            for (ReservationItemResponse res : locked) {
                if (res.status() == ReservationStatus.RELEASED) {
                    outcome = "conflict";
                    throw new InventoryException(
                            HttpStatus.CONFLICT,
                            "RESERVATION_ALREADY_RELEASED",
                            "Cannot confirm already released reservation for orderId: " + orderId,
                            res.sku()
                    );
                }
                if (res.status() == ReservationStatus.EXPIRED) {
                    outcome = "expired";
                    throw new InventoryException(
                            HttpStatus.CONFLICT,
                            "RESERVATION_EXPIRED",
                            "Cannot confirm expired reservation for orderId: " + orderId,
                            res.sku()
                    );
                }
                if (res.status() == ReservationStatus.HELD && !now.isBefore(res.expiresAt())) {
                    outcome = "expired";
                    throw new InventoryException(
                            HttpStatus.CONFLICT,
                            "RESERVATION_EXPIRED",
                            "Reservation has expired and cannot be confirmed for orderId: " + orderId,
                            res.sku()
                    );
                }
            }

            // Locked rows are already ordered sku ASC -> deadlock-free stock_item updates
            List<ReservationItemResponse> confirmedItems = new ArrayList<>(locked.size());
            for (ReservationItemResponse res : locked) {
                if (res.status() == ReservationStatus.HELD) {
                    int transitioned = repository.transitionReservationStatus(
                            res.id(), ReservationStatus.HELD, ReservationStatus.CONFIRMED, now
                    );
                    if (transitioned != 1) {
                        outcome = "conflict";
                        throw new InventoryException(
                                HttpStatus.CONFLICT,
                                "RESERVATION_STATE_CONFLICT",
                                "Failed to transition reservation to CONFIRMED for sku: " + res.sku(),
                                res.sku()
                        );
                    }
                    int stockUpdated = repository.confirmStockDeduction(res.sku(), res.quantity(), now);
                    if (stockUpdated != 1) {
                        throw new IllegalStateException(
                                "Stock invariant violation during confirm for sku=" + res.sku()
                        );
                    }
                    confirmedItems.add(new ReservationItemResponse(
                            res.id(), res.orderId(), res.sku(), res.quantity(),
                            ReservationStatus.CONFIRMED, res.expiresAt(), res.createdAt(), now
                    ));
                } else {
                    confirmedItems.add(res);
                }
            }

            outcome = "success";
            return new ReservationOrderResponse(orderId, ReservationStatus.CONFIRMED, confirmedItems);
        } finally {
            metrics.recordReservationOutcome("confirm", outcome, System.nanoTime() - startNanos);
        }
    }

    @Transactional
    public ReservationOrderResponse release(UUID orderId) {
        return releaseInCurrentTransaction(orderId);
    }

    public ReservationOrderResponse releaseInCurrentTransaction(UUID orderId) {
        long startNanos = System.nanoTime();
        String outcome = "error";
        try {
            if (orderId == null) {
                throw new InventoryException(HttpStatus.BAD_REQUEST, "INVALID_PARAMETER", "orderId is required");
            }

            List<ReservationItemResponse> locked = repository.lockOrderReservationsForUpdate(orderId);
            if (locked.isEmpty()) {
                outcome = "not_found";
                throw new InventoryException(
                        HttpStatus.NOT_FOUND,
                        "RESERVATION_NOT_FOUND",
                        "No reservations found for orderId: " + orderId
                );
            }

            for (ReservationItemResponse res : locked) {
                if (res.status() == ReservationStatus.CONFIRMED) {
                    outcome = "conflict";
                    throw new InventoryException(
                            HttpStatus.CONFLICT,
                            "RESERVATION_ALREADY_CONFIRMED",
                            "Cannot release already confirmed reservation for orderId: " + orderId,
                            res.sku()
                    );
                }
            }

            boolean allTerminalFree = locked.stream()
                    .allMatch(r -> r.status() == ReservationStatus.RELEASED || r.status() == ReservationStatus.EXPIRED);
            if (allTerminalFree) {
                outcome = "replayed";
                return toOrderResponse(orderId, locked);
            }

            Instant now = Instant.now(clock);
            List<ReservationItemResponse> releasedItems = new ArrayList<>(locked.size());
            for (ReservationItemResponse res : locked) {
                if (res.status() == ReservationStatus.HELD) {
                    int transitioned = repository.transitionReservationStatus(
                            res.id(), ReservationStatus.HELD, ReservationStatus.RELEASED, now
                    );
                    if (transitioned != 1) {
                        outcome = "conflict";
                        throw new InventoryException(
                                HttpStatus.CONFLICT,
                                "RESERVATION_STATE_CONFLICT",
                                "Failed to transition reservation to RELEASED for sku: " + res.sku(),
                                res.sku()
                        );
                    }
                    int stockUpdated = repository.releaseReservedStock(res.sku(), res.quantity(), now);
                    if (stockUpdated != 1) {
                        throw new IllegalStateException(
                                "Stock invariant violation during release for sku=" + res.sku()
                        );
                    }
                    releasedItems.add(new ReservationItemResponse(
                            res.id(), res.orderId(), res.sku(), res.quantity(),
                            ReservationStatus.RELEASED, res.expiresAt(), res.createdAt(), now
                    ));
                } else {
                    releasedItems.add(res);
                }
            }

            outcome = "success";
            return new ReservationOrderResponse(orderId, ReservationStatus.RELEASED, releasedItems);
        } finally {
            metrics.recordReservationOutcome("release", outcome, System.nanoTime() - startNanos);
        }
    }

    @Transactional(readOnly = true)
    public StockItemResponse getStock(String rawSku) {
        String sku = validateSku(rawSku);
        return repository.findStock(sku)
                .orElseThrow(() -> new InventoryException(
                        HttpStatus.NOT_FOUND,
                        "SKU_NOT_FOUND",
                        "Unknown SKU: " + sku,
                        sku
                ));
    }

    @Transactional
    public StockItemResponse upsertStock(String rawSku, int onHand) {
        String sku = validateSku(rawSku);
        if (onHand < 0) {
            throw new InventoryException(HttpStatus.BAD_REQUEST, "INVALID_PARAMETER", "onHand must be >= 0");
        }
        Instant now = Instant.now(clock);
        boolean inserted = repository.insertStockIfAbsent(sku, onHand, now);
        if (!inserted) {
            int updated = repository.updateStockOnHand(sku, onHand, now);
            if (updated == 0) {
                throw new InventoryException(
                        HttpStatus.CONFLICT,
                        "INVALID_STOCK_LEVEL",
                        "Cannot set onHand=" + onHand + " below currently reserved quantity for SKU: " + sku,
                        sku
                );
            }
        }
        return repository.findStock(sku)
                .orElseThrow(() -> new IllegalStateException("Stock item missing immediately after upsert: " + sku));
    }

    List<CanonicalItem> canonicalizeItems(List<ReserveItemRequest> items) {
        if (items == null || items.isEmpty()) {
            throw new InventoryException(HttpStatus.BAD_REQUEST, "INVALID_PARAMETER", "items must not be empty");
        }
        Set<String> seenSkus = new HashSet<>(items.size());
        List<CanonicalItem> canonical = new ArrayList<>(items.size());
        for (ReserveItemRequest item : items) {
            if (item == null || item.quantity() == null || item.quantity() <= 0) {
                throw new InventoryException(HttpStatus.BAD_REQUEST, "INVALID_PARAMETER", "Each item must have quantity > 0");
            }
            String sku = validateSku(item.sku());
            if (!seenSkus.add(sku)) {
                throw new InventoryException(
                        HttpStatus.BAD_REQUEST,
                        "DUPLICATE_SKU",
                        "Duplicate SKU in reservation request: " + sku,
                        sku
                );
            }
            canonical.add(new CanonicalItem(sku, item.quantity()));
        }
        canonical.sort(Comparator.comparing(CanonicalItem::sku));
        return canonical;
    }

    String validateSku(String rawSku) {
        if (rawSku == null || rawSku.isBlank()) {
            throw new InventoryException(HttpStatus.BAD_REQUEST, "INVALID_PARAMETER", "sku is required");
        }
        String trimmed = rawSku.trim();
        if (trimmed.length() > MAX_SKU_LENGTH) {
            throw new InventoryException(HttpStatus.BAD_REQUEST, "INVALID_PARAMETER", "sku exceeds max length 64");
        }
        return trimmed;
    }

    String validateIdempotencyKey(String rawKey) {
        if (rawKey == null || rawKey.isBlank()) {
            throw new InventoryException(
                    HttpStatus.BAD_REQUEST,
                    "MISSING_IDEMPOTENCY_KEY",
                    "Idempotency-Key header is required"
            );
        }
        String trimmed = rawKey.trim();
        if (trimmed.length() > MAX_IDEMPOTENCY_KEY_LENGTH || trimmed.chars().anyMatch(Character::isWhitespace)) {
            throw new InventoryException(
                    HttpStatus.BAD_REQUEST,
                    "INVALID_IDEMPOTENCY_KEY",
                    "Idempotency-Key must be 1..128 non-whitespace characters"
            );
        }
        return trimmed;
    }

    static String computeFingerprint(UUID orderId, List<CanonicalItem> sortedItems) {
        StringBuilder sb = new StringBuilder(orderId.toString()).append('|');
        for (int i = 0; i < sortedItems.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(sortedItems.get(i).sku()).append(':').append(sortedItems.get(i).quantity());
        }
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(sb.toString().getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 unavailable", ex);
        }
    }

    private ReservationOrderResponse toOrderResponse(UUID orderId, List<ReservationItemResponse> items) {
        ReservationStatus aggregateStatus = items.isEmpty() ? ReservationStatus.RELEASED : items.getFirst().status();
        return new ReservationOrderResponse(orderId, aggregateStatus, items);
    }

    record CanonicalItem(String sku, int quantity) {
    }

    public record ReserveOutcome(ReservationOrderResponse response, boolean replayed) {
    }
}
