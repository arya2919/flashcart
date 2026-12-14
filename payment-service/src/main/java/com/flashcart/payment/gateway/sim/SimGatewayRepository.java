package com.flashcart.payment.gateway.sim;

import com.flashcart.payment.gateway.sim.SimGatewayDtos.SimChargeResponse;
import com.flashcart.payment.gateway.sim.SimGatewayDtos.SimRefundResponse;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
@Profile("sim-gateway")
public class SimGatewayRepository {

    private static final RowMapper<ChargeRow> CHARGE_ROW_MAPPER = (rs, rowNum) -> new ChargeRow(
            rs.getString("idempotency_key"),
            rs.getString("gateway_ref"),
            rs.getObject("order_id", UUID.class),
            rs.getLong("amount_cents"),
            rs.getString("currency"),
            rs.getString("status"),
            rs.getString("failure_reason"),
            rs.getString("request_fingerprint"),
            rs.getInt("http_attempts"),
            rs.getTimestamp("created_at").toInstant(),
            rs.getTimestamp("updated_at").toInstant()
    );

    private static final RowMapper<RefundRow> REFUND_ROW_MAPPER = (rs, rowNum) -> new RefundRow(
            rs.getString("idempotency_key"),
            rs.getString("gateway_refund_ref"),
            rs.getString("charge_gateway_ref"),
            rs.getLong("amount_cents"),
            rs.getString("currency"),
            rs.getString("status"),
            rs.getString("failure_reason"),
            rs.getString("request_fingerprint"),
            rs.getInt("http_attempts"),
            rs.getTimestamp("created_at").toInstant(),
            rs.getTimestamp("updated_at").toInstant()
    );

    private final JdbcTemplate jdbcTemplate;

    public SimGatewayRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public boolean insertChargeIfAbsent(
            String idempotencyKey,
            String gatewayRef,
            UUID orderId,
            long amountCents,
            String currency,
            String status,
            String failureReason,
            String requestFingerprint,
            Instant now
    ) {
        Timestamp ts = Timestamp.from(now);
        int inserted = jdbcTemplate.update(
                "INSERT INTO sim_gateway_charge ("
                        + "idempotency_key, gateway_ref, order_id, amount_cents, currency, status, "
                        + "failure_reason, request_fingerprint, http_attempts, created_at, updated_at) "
                        + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?) "
                        + "ON CONFLICT (idempotency_key) DO NOTHING",
                idempotencyKey, gatewayRef, orderId, amountCents, currency, status,
                failureReason, requestFingerprint, ts, ts
        );
        return inserted == 1;
    }

    public Optional<ChargeRow> findChargeByKey(String idempotencyKey) {
        List<ChargeRow> rows = jdbcTemplate.query(
                "SELECT idempotency_key, gateway_ref, order_id, amount_cents, currency, status, "
                        + "failure_reason, request_fingerprint, http_attempts, created_at, updated_at "
                        + "FROM sim_gateway_charge WHERE idempotency_key = ?",
                CHARGE_ROW_MAPPER,
                idempotencyKey
        );
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.getFirst());
    }

    public Optional<ChargeRow> findChargeByGatewayRef(String gatewayRef) {
        List<ChargeRow> rows = jdbcTemplate.query(
                "SELECT idempotency_key, gateway_ref, order_id, amount_cents, currency, status, "
                        + "failure_reason, request_fingerprint, http_attempts, created_at, updated_at "
                        + "FROM sim_gateway_charge WHERE gateway_ref = ?",
                CHARGE_ROW_MAPPER,
                gatewayRef
        );
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.getFirst());
    }

    public ChargeRow incrementChargeHttpAttempts(String idempotencyKey, Instant now) {
        return jdbcTemplate.queryForObject(
                "UPDATE sim_gateway_charge SET http_attempts = http_attempts + 1, updated_at = ? "
                        + "WHERE idempotency_key = ? "
                        + "RETURNING idempotency_key, gateway_ref, order_id, amount_cents, currency, status, "
                        + "failure_reason, request_fingerprint, http_attempts, created_at, updated_at",
                CHARGE_ROW_MAPPER,
                Timestamp.from(now),
                idempotencyKey
        );
    }

    public boolean insertRefundIfAbsent(
            String idempotencyKey,
            String gatewayRefundRef,
            String chargeGatewayRef,
            long amountCents,
            String currency,
            String status,
            String failureReason,
            String requestFingerprint,
            Instant now
    ) {
        Timestamp ts = Timestamp.from(now);
        int inserted = jdbcTemplate.update(
                "INSERT INTO sim_gateway_refund ("
                        + "idempotency_key, gateway_refund_ref, charge_gateway_ref, amount_cents, currency, status, "
                        + "failure_reason, request_fingerprint, http_attempts, created_at, updated_at) "
                        + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?) "
                        + "ON CONFLICT (idempotency_key) DO NOTHING",
                idempotencyKey, gatewayRefundRef, chargeGatewayRef, amountCents, currency, status,
                failureReason, requestFingerprint, ts, ts
        );
        return inserted == 1;
    }

    public Optional<RefundRow> findRefundByKey(String idempotencyKey) {
        List<RefundRow> rows = jdbcTemplate.query(
                "SELECT idempotency_key, gateway_refund_ref, charge_gateway_ref, amount_cents, currency, status, "
                        + "failure_reason, request_fingerprint, http_attempts, created_at, updated_at "
                        + "FROM sim_gateway_refund WHERE idempotency_key = ?",
                REFUND_ROW_MAPPER,
                idempotencyKey
        );
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.getFirst());
    }

    public RefundRow incrementRefundHttpAttempts(String idempotencyKey, Instant now) {
        return jdbcTemplate.queryForObject(
                "UPDATE sim_gateway_refund SET http_attempts = http_attempts + 1, updated_at = ? "
                        + "WHERE idempotency_key = ? "
                        + "RETURNING idempotency_key, gateway_refund_ref, charge_gateway_ref, amount_cents, currency, status, "
                        + "failure_reason, request_fingerprint, http_attempts, created_at, updated_at",
                REFUND_ROW_MAPPER,
                Timestamp.from(now),
                idempotencyKey
        );
    }

    public record ChargeRow(
            String idempotencyKey,
            String gatewayRef,
            UUID orderId,
            long amountCents,
            String currency,
            String status,
            String failureReason,
            String requestFingerprint,
            int httpAttempts,
            Instant createdAt,
            Instant updatedAt
    ) {
        SimChargeResponse toResponse() {
            return new SimChargeResponse(
                    idempotencyKey, gatewayRef, orderId, amountCents, currency,
                    status, failureReason, httpAttempts, createdAt, updatedAt
            );
        }
    }

    public record RefundRow(
            String idempotencyKey,
            String gatewayRefundRef,
            String chargeGatewayRef,
            long amountCents,
            String currency,
            String status,
            String failureReason,
            String requestFingerprint,
            int httpAttempts,
            Instant createdAt,
            Instant updatedAt
    ) {
        SimRefundResponse toResponse() {
            return new SimRefundResponse(
                    idempotencyKey, gatewayRefundRef, chargeGatewayRef, amountCents, currency,
                    status, failureReason, httpAttempts, createdAt, updatedAt
            );
        }
    }
}
