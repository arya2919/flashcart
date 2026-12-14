package com.flashcart.inventory.repository;

import com.flashcart.inventory.api.dto.ReservationItemResponse;
import com.flashcart.inventory.api.dto.StockItemResponse;
import com.flashcart.inventory.domain.ReservationStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public class InventoryJdbcRepository {

    private static final RowMapper<StockItemResponse> STOCK_ROW_MAPPER = (rs, rowNum) -> StockItemResponse.of(
            rs.getString("sku"),
            rs.getInt("on_hand"),
            rs.getInt("reserved"),
            rs.getLong("version"),
            rs.getTimestamp("updated_at").toInstant()
    );

    private static final RowMapper<ReservationItemResponse> RESERVATION_ROW_MAPPER = (rs, rowNum) ->
            new ReservationItemResponse(
                    rs.getObject("id", UUID.class),
                    rs.getObject("order_id", UUID.class),
                    rs.getString("sku"),
                    rs.getInt("quantity"),
                    ReservationStatus.valueOf(rs.getString("status")),
                    rs.getTimestamp("expires_at").toInstant(),
                    rs.getTimestamp("created_at").toInstant(),
                    rs.getTimestamp("updated_at").toInstant()
            );

    private static final RowMapper<ReservationOrderRecord> ORDER_RECORD_MAPPER = (rs, rowNum) ->
            new ReservationOrderRecord(
                    rs.getObject("order_id", UUID.class),
                    rs.getString("idempotency_key"),
                    rs.getString("request_fingerprint"),
                    rs.getTimestamp("created_at").toInstant()
            );

    private final JdbcTemplate jdbcTemplate;

    public InventoryJdbcRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public boolean claimReservationOrder(UUID orderId, String idempotencyKey, String fingerprint, Instant now) {
        int inserted = jdbcTemplate.update(
                "INSERT INTO reservation_order (order_id, idempotency_key, request_fingerprint, created_at) "
                        + "VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING",
                orderId,
                idempotencyKey,
                fingerprint,
                Timestamp.from(now)
        );
        return inserted == 1;
    }

    public List<ReservationOrderRecord> findConflictingOrderClaims(UUID orderId, String idempotencyKey) {
        return jdbcTemplate.query(
                "SELECT order_id, idempotency_key, request_fingerprint, created_at "
                        + "FROM reservation_order WHERE order_id = ? OR idempotency_key = ?",
                ORDER_RECORD_MAPPER,
                orderId,
                idempotencyKey
        );
    }

    public int conditionalReserveStock(String sku, int quantity, Instant now) {
        return jdbcTemplate.update(
                "UPDATE stock_item SET reserved = reserved + ?, version = version + 1, updated_at = ? "
                        + "WHERE sku = ? AND on_hand - reserved >= ?",
                quantity,
                Timestamp.from(now),
                sku,
                quantity
        );
    }

    public boolean stockExists(String sku) {
        Boolean exists = jdbcTemplate.queryForObject(
                "SELECT EXISTS (SELECT 1 FROM stock_item WHERE sku = ?)",
                Boolean.class,
                sku
        );
        return Boolean.TRUE.equals(exists);
    }

    public void insertReservation(
            UUID id,
            UUID orderId,
            String sku,
            int quantity,
            ReservationStatus status,
            Instant expiresAt,
            Instant now
    ) {
        Timestamp tsNow = Timestamp.from(now);
        jdbcTemplate.update(
                "INSERT INTO reservation (id, order_id, sku, quantity, status, expires_at, created_at, updated_at) "
                        + "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                id,
                orderId,
                sku,
                quantity,
                status.name(),
                Timestamp.from(expiresAt),
                tsNow,
                tsNow
        );
    }

    public List<ReservationItemResponse> lockOrderReservationsForUpdate(UUID orderId) {
        return jdbcTemplate.query(
                "SELECT id, order_id, sku, quantity, status, expires_at, created_at, updated_at "
                        + "FROM reservation WHERE order_id = ? ORDER BY sku ASC, id ASC FOR UPDATE",
                RESERVATION_ROW_MAPPER,
                orderId
        );
    }

    public List<ReservationItemResponse> findOrderReservations(UUID orderId) {
        return jdbcTemplate.query(
                "SELECT id, order_id, sku, quantity, status, expires_at, created_at, updated_at "
                        + "FROM reservation WHERE order_id = ? ORDER BY sku ASC, id ASC",
                RESERVATION_ROW_MAPPER,
                orderId
        );
    }

    public int transitionReservationStatus(
            UUID reservationId,
            ReservationStatus fromStatus,
            ReservationStatus toStatus,
            Instant now
    ) {
        return jdbcTemplate.update(
                "UPDATE reservation SET status = ?, updated_at = ? WHERE id = ? AND status = ?",
                toStatus.name(),
                Timestamp.from(now),
                reservationId,
                fromStatus.name()
        );
    }

    public int confirmStockDeduction(String sku, int quantity, Instant now) {
        return jdbcTemplate.update(
                "UPDATE stock_item SET on_hand = on_hand - ?, reserved = reserved - ?, version = version + 1, updated_at = ? "
                        + "WHERE sku = ? AND reserved >= ? AND on_hand >= ?",
                quantity,
                quantity,
                Timestamp.from(now),
                sku,
                quantity,
                quantity
        );
    }

    public int releaseReservedStock(String sku, int quantity, Instant now) {
        return jdbcTemplate.update(
                "UPDATE stock_item SET reserved = reserved - ?, version = version + 1, updated_at = ? "
                        + "WHERE sku = ? AND reserved >= ?",
                quantity,
                Timestamp.from(now),
                sku,
                quantity
        );
    }

    public Optional<StockItemResponse> findStock(String sku) {
        List<StockItemResponse> rows = jdbcTemplate.query(
                "SELECT sku, on_hand, reserved, version, updated_at FROM stock_item WHERE sku = ?",
                STOCK_ROW_MAPPER,
                sku
        );
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.getFirst());
    }

    public boolean insertStockIfAbsent(String sku, int onHand, Instant now) {
        int inserted = jdbcTemplate.update(
                "INSERT INTO stock_item (sku, on_hand, reserved, version, updated_at) "
                        + "VALUES (?, ?, 0, 0, ?) ON CONFLICT (sku) DO NOTHING",
                sku,
                onHand,
                Timestamp.from(now)
        );
        return inserted == 1;
    }

    public int updateStockOnHand(String sku, int onHand, Instant now) {
        return jdbcTemplate.update(
                "UPDATE stock_item SET on_hand = ?, version = version + 1, updated_at = ? "
                        + "WHERE sku = ? AND ? >= reserved",
                onHand,
                Timestamp.from(now),
                sku,
                onHand
        );
    }

    public List<UUID> claimExpiredOrderIdsForUpdateSkipLocked(Instant now, int limit) {
        return jdbcTemplate.query(
                "SELECT ro.order_id "
                        + "FROM reservation_order ro "
                        + "WHERE EXISTS ("
                        + "  SELECT 1 FROM reservation r "
                        + "  WHERE r.order_id = ro.order_id "
                        + "    AND r.status = 'HELD' "
                        + "    AND r.expires_at <= ?"
                        + ") "
                        + "ORDER BY ro.order_id ASC "
                        + "LIMIT ? "
                        + "FOR UPDATE OF ro SKIP LOCKED",
                (rs, rowNum) -> rs.getObject("order_id", UUID.class),
                Timestamp.from(now),
                limit
        );
    }

    public List<ReservationItemResponse> lockHeldReservationsForOrders(List<UUID> orderIds) {
        if (orderIds == null || orderIds.isEmpty()) {
            return List.of();
        }
        return jdbcTemplate.query(
                con -> {
                    PreparedStatement ps = con.prepareStatement(
                            "SELECT id, order_id, sku, quantity, status, expires_at, created_at, updated_at "
                                    + "FROM reservation "
                                    + "WHERE order_id = ANY(?) AND status = 'HELD' "
                                    + "ORDER BY sku ASC, id ASC "
                                    + "FOR UPDATE"
                    );
                    ps.setArray(1, con.createArrayOf("uuid", orderIds.toArray(UUID[]::new)));
                    return ps;
                },
                RESERVATION_ROW_MAPPER
        );
    }

    public record ReservationOrderRecord(
            UUID orderId,
            String idempotencyKey,
            String requestFingerprint,
            Instant createdAt
    ) {
    }
}
