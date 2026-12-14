package com.flashcart.payment.repository;

import com.flashcart.payment.api.dto.PaymentDtos.PaymentResponse;
import com.flashcart.payment.api.dto.PaymentDtos.RefundResponse;
import com.flashcart.payment.domain.PaymentStatus;
import com.flashcart.payment.domain.RefundStatus;
import com.flashcart.outbox.OutboxTraceContext;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public class PaymentJdbcRepository {

    private static final RowMapper<PaymentRow> PAYMENT_MAPPER = (rs, rowNum) -> {
        Timestamp lastAttempt = rs.getTimestamp("last_attempt_at");
        return new PaymentRow(
                rs.getObject("id", UUID.class),
                rs.getObject("order_id", UUID.class),
                rs.getLong("amount_cents"),
                rs.getString("currency"),
                PaymentStatus.valueOf(rs.getString("status")),
                rs.getString("gateway_ref"),
                rs.getString("gateway_idempotency_key"),
                rs.getString("idempotency_key"),
                rs.getString("request_fingerprint"),
                rs.getInt("attempts"),
                rs.getString("failure_reason"),
                lastAttempt == null ? null : lastAttempt.toInstant(),
                rs.getLong("version"),
                rs.getTimestamp("created_at").toInstant(),
                rs.getTimestamp("updated_at").toInstant()
        );
    };

    private static final RowMapper<RefundRow> REFUND_MAPPER = (rs, rowNum) -> {
        Timestamp lastAttempt = rs.getTimestamp("last_attempt_at");
        return new RefundRow(
                rs.getObject("id", UUID.class),
                rs.getObject("payment_id", UUID.class),
                rs.getObject("order_id", UUID.class),
                rs.getLong("amount_cents"),
                rs.getString("currency"),
                RefundStatus.valueOf(rs.getString("status")),
                rs.getString("idempotency_key"),
                rs.getString("gateway_idempotency_key"),
                rs.getString("gateway_refund_ref"),
                rs.getString("request_fingerprint"),
                rs.getInt("attempts"),
                rs.getString("failure_reason"),
                lastAttempt == null ? null : lastAttempt.toInstant(),
                rs.getLong("version"),
                rs.getTimestamp("created_at").toInstant(),
                rs.getTimestamp("updated_at").toInstant()
        );
    };

    private final JdbcTemplate jdbcTemplate;
    private final OutboxTraceContext traceContext;

    public PaymentJdbcRepository(
            JdbcTemplate jdbcTemplate,
            ObjectProvider<OutboxTraceContext> traceContextProvider
    ) {
        this.jdbcTemplate = jdbcTemplate;
        this.traceContext = traceContextProvider.getIfAvailable(OutboxTraceContext::noop);
    }

    public boolean insertInitiatedPayment(
            UUID id,
            UUID orderId,
            long amountCents,
            String currency,
            String gatewayIdempotencyKey,
            String idempotencyKey,
            String requestFingerprint,
            Instant now
    ) {
        Timestamp ts = Timestamp.from(now);
        int inserted = jdbcTemplate.update(
                "INSERT INTO payment ("
                        + "id, order_id, amount_cents, currency, status, gateway_ref, gateway_idempotency_key, "
                        + "idempotency_key, request_fingerprint, attempts, failure_reason, last_attempt_at, "
                        + "version, created_at, updated_at) "
                        + "VALUES (?, ?, ?, ?, 'INITIATED', NULL, ?, ?, ?, 0, NULL, NULL, 0, ?, ?) "
                        + "ON CONFLICT DO NOTHING",
                id, orderId, amountCents, currency, gatewayIdempotencyKey, idempotencyKey, requestFingerprint, ts, ts
        );
        return inserted == 1;
    }

    public List<PaymentRow> findByOrderIdOrIdempotencyKey(UUID orderId, String idempotencyKey) {
        return jdbcTemplate.query(
                "SELECT id, order_id, amount_cents, currency, status, gateway_ref, gateway_idempotency_key, "
                        + "idempotency_key, request_fingerprint, attempts, failure_reason, last_attempt_at, "
                        + "version, created_at, updated_at "
                        + "FROM payment WHERE order_id = ? OR idempotency_key = ?",
                PAYMENT_MAPPER,
                orderId,
                idempotencyKey
        );
    }

    public Optional<PaymentRow> findByOrderId(UUID orderId) {
        List<PaymentRow> rows = jdbcTemplate.query(
                "SELECT id, order_id, amount_cents, currency, status, gateway_ref, gateway_idempotency_key, "
                        + "idempotency_key, request_fingerprint, attempts, failure_reason, last_attempt_at, "
                        + "version, created_at, updated_at "
                        + "FROM payment WHERE order_id = ?",
                PAYMENT_MAPPER,
                orderId
        );
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.getFirst());
    }

    public Optional<PaymentRow> findById(UUID paymentId) {
        List<PaymentRow> rows = jdbcTemplate.query(
                "SELECT id, order_id, amount_cents, currency, status, gateway_ref, gateway_idempotency_key, "
                        + "idempotency_key, request_fingerprint, attempts, failure_reason, last_attempt_at, "
                        + "version, created_at, updated_at "
                        + "FROM payment WHERE id = ?",
                PAYMENT_MAPPER,
                paymentId
        );
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.getFirst());
    }

    public int updatePaymentOutcome(
            UUID id,
            long expectedVersion,
            PaymentStatus newStatus,
            String gatewayRef,
            String failureReason,
            Instant now
    ) {
        Timestamp ts = Timestamp.from(now);
        return jdbcTemplate.update(
                "UPDATE payment SET status = ?, gateway_ref = COALESCE(?, gateway_ref), failure_reason = ?, "
                        + "attempts = attempts + 1, last_attempt_at = ?, version = version + 1, updated_at = ? "
                        + "WHERE id = ? AND version = ?",
                newStatus.name(),
                gatewayRef,
                failureReason,
                ts,
                ts,
                id,
                expectedVersion
        );
    }

    /**
     * Claims a bounded batch of UNKNOWN or stale INITIATED payments for reconciliation using
     * FOR UPDATE SKIP LOCKED and advances their lease timestamp so concurrent instances never overlap.
     */
    public List<PaymentRow> claimPaymentsForReconciliation(
            Instant staleInitiatedCutoff,
            Instant leaseCutoff,
            Instant now,
            int batchSize
    ) {
        Timestamp tsNow = Timestamp.from(now);
        return jdbcTemplate.query(
                "WITH candidates AS ("
                        + "  SELECT id FROM payment "
                        + "  WHERE (status = 'UNKNOWN' AND (last_attempt_at IS NULL OR last_attempt_at <= ?)) "
                        + "     OR (status = 'INITIATED' AND updated_at <= ? AND (last_attempt_at IS NULL OR last_attempt_at <= ?)) "
                        + "  ORDER BY updated_at ASC, id ASC "
                        + "  LIMIT ? "
                        + "  FOR UPDATE SKIP LOCKED"
                        + ") "
                        + "UPDATE payment p "
                        + "SET last_attempt_at = ?, version = version + 1, updated_at = ? "
                        + "FROM candidates c "
                        + "WHERE p.id = c.id "
                        + "RETURNING p.id, p.order_id, p.amount_cents, p.currency, p.status, p.gateway_ref, "
                        + "p.gateway_idempotency_key, p.idempotency_key, p.request_fingerprint, p.attempts, "
                        + "p.failure_reason, p.last_attempt_at, p.version, p.created_at, p.updated_at",
                PAYMENT_MAPPER,
                Timestamp.from(leaseCutoff),
                Timestamp.from(staleInitiatedCutoff),
                Timestamp.from(leaseCutoff),
                batchSize,
                tsNow,
                tsNow
        );
    }

    public long countUnknownPayments() {
        Long count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM payment WHERE status = 'UNKNOWN'",
                Long.class
        );
        return count != null ? count : 0L;
    }

    public boolean insertInitiatedRefund(
            UUID id,
            UUID paymentId,
            UUID orderId,
            long amountCents,
            String currency,
            String idempotencyKey,
            String gatewayIdempotencyKey,
            String requestFingerprint,
            Instant now
    ) {
        Timestamp ts = Timestamp.from(now);
        int inserted = jdbcTemplate.update(
                "INSERT INTO payment_refund ("
                        + "id, payment_id, order_id, amount_cents, currency, status, idempotency_key, "
                        + "gateway_idempotency_key, gateway_refund_ref, request_fingerprint, attempts, "
                        + "failure_reason, last_attempt_at, version, created_at, updated_at) "
                        + "VALUES (?, ?, ?, ?, ?, 'INITIATED', ?, ?, NULL, ?, 0, NULL, NULL, 0, ?, ?) "
                        + "ON CONFLICT DO NOTHING",
                id, paymentId, orderId, amountCents, currency, idempotencyKey, gatewayIdempotencyKey,
                requestFingerprint, ts, ts
        );
        return inserted == 1;
    }

    public List<RefundRow> findRefundByOrderOrKey(UUID orderId, String idempotencyKey) {
        return jdbcTemplate.query(
                "SELECT id, payment_id, order_id, amount_cents, currency, status, idempotency_key, "
                        + "gateway_idempotency_key, gateway_refund_ref, request_fingerprint, attempts, "
                        + "failure_reason, last_attempt_at, version, created_at, updated_at "
                        + "FROM payment_refund WHERE order_id = ? OR idempotency_key = ?",
                REFUND_MAPPER,
                orderId,
                idempotencyKey
        );
    }

    public int updateRefundOutcome(
            UUID id,
            long expectedVersion,
            RefundStatus newStatus,
            String gatewayRefundRef,
            String failureReason,
            Instant now
    ) {
        Timestamp ts = Timestamp.from(now);
        return jdbcTemplate.update(
                "UPDATE payment_refund SET status = ?, gateway_refund_ref = COALESCE(?, gateway_refund_ref), "
                        + "failure_reason = ?, attempts = attempts + 1, last_attempt_at = ?, "
                        + "version = version + 1, updated_at = ? "
                        + "WHERE id = ? AND version = ?",
                newStatus.name(),
                gatewayRefundRef,
                failureReason,
                ts,
                ts,
                id,
                expectedVersion
        );
    }

    public List<RefundRow> claimRefundsForReconciliation(
            Instant staleInitiatedCutoff,
            Instant leaseCutoff,
            Instant now,
            int batchSize
    ) {
        Timestamp tsNow = Timestamp.from(now);
        return jdbcTemplate.query(
                "WITH candidates AS ("
                        + "  SELECT id FROM payment_refund "
                        + "  WHERE (status = 'UNKNOWN' AND (last_attempt_at IS NULL OR last_attempt_at <= ?)) "
                        + "     OR (status = 'INITIATED' AND updated_at <= ? AND (last_attempt_at IS NULL OR last_attempt_at <= ?)) "
                        + "  ORDER BY updated_at ASC, id ASC "
                        + "  LIMIT ? "
                        + "  FOR UPDATE SKIP LOCKED"
                        + ") "
                        + "UPDATE payment_refund r "
                        + "SET last_attempt_at = ?, version = version + 1, updated_at = ? "
                        + "FROM candidates c "
                        + "WHERE r.id = c.id "
                        + "RETURNING r.id, r.payment_id, r.order_id, r.amount_cents, r.currency, r.status, "
                        + "r.idempotency_key, r.gateway_idempotency_key, r.gateway_refund_ref, r.request_fingerprint, "
                        + "r.attempts, r.failure_reason, r.last_attempt_at, r.version, r.created_at, r.updated_at",
                REFUND_MAPPER,
                Timestamp.from(leaseCutoff),
                Timestamp.from(staleInitiatedCutoff),
                Timestamp.from(leaseCutoff),
                batchSize,
                tsNow,
                tsNow
        );
    }

    public void insertOutboxEvent(
            UUID eventId,
            String aggregateType,
            UUID aggregateId,
            String eventType,
            String payloadJson,
            Instant now
    ) {
        OutboxTraceContext.TraceHeaders traceHeaders = traceContext.captureCurrent();
        jdbcTemplate.update(
                "INSERT INTO outbox_event (id, aggregate_type, aggregate_id, event_type, payload, created_at, published_at, traceparent, tracestate) "
                        + "VALUES (?, ?, ?, ?, CAST(? AS jsonb), ?, NULL, ?, ?)",
                eventId,
                aggregateType,
                aggregateId,
                eventType,
                payloadJson,
                Timestamp.from(now),
                traceHeaders.traceparent(),
                traceHeaders.tracestate()
        );
    }

    public record PaymentRow(
            UUID id,
            UUID orderId,
            long amountCents,
            String currency,
            PaymentStatus status,
            String gatewayRef,
            String gatewayIdempotencyKey,
            String idempotencyKey,
            String requestFingerprint,
            int attempts,
            String failureReason,
            Instant lastAttemptAt,
            long version,
            Instant createdAt,
            Instant updatedAt
    ) {
        public PaymentResponse toResponse() {
            return new PaymentResponse(
                    id, orderId, amountCents, currency, status, gatewayRef,
                    idempotencyKey, attempts, failureReason, version, createdAt, updatedAt
            );
        }
    }

    public record RefundRow(
            UUID id,
            UUID paymentId,
            UUID orderId,
            long amountCents,
            String currency,
            RefundStatus status,
            String idempotencyKey,
            String gatewayIdempotencyKey,
            String gatewayRefundRef,
            String requestFingerprint,
            int attempts,
            String failureReason,
            Instant lastAttemptAt,
            long version,
            Instant createdAt,
            Instant updatedAt
    ) {
        public RefundResponse toResponse() {
            return new RefundResponse(
                    id, paymentId, orderId, amountCents, currency, status, gatewayRefundRef,
                    idempotencyKey, attempts, failureReason, version, createdAt, updatedAt
            );
        }
    }
}
