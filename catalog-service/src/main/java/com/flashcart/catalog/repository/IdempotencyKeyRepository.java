package com.flashcart.catalog.repository;

import com.flashcart.catalog.domain.IdempotencyKeyEntity;
import com.flashcart.catalog.domain.IdempotencyKeyId;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface IdempotencyKeyRepository extends JpaRepository<IdempotencyKeyEntity, IdempotencyKeyId> {

    @Modifying
    @Query(
            value = "INSERT INTO idempotency_key (key, operation, request_hash, status) "
                    + "VALUES (:key, :operation, :requestHash, 'IN_PROGRESS') "
                    + "ON CONFLICT (key, operation) DO NOTHING",
            nativeQuery = true
    )
    int tryClaim(
            @Param("key") String key,
            @Param("operation") String operation,
            @Param("requestHash") String requestHash
    );

    @Modifying
    @Query(
            value = "UPDATE idempotency_key "
                    + "SET status = 'COMPLETED', response_status = :responseStatus, "
                    + "response_location = :responseLocation, response_body = CAST(:responseBody AS jsonb) "
                    + "WHERE key = :key AND operation = :operation",
            nativeQuery = true
    )
    int markCompleted(
            @Param("key") String key,
            @Param("operation") String operation,
            @Param("responseStatus") int responseStatus,
            @Param("responseLocation") String responseLocation,
            @Param("responseBody") String responseBody
    );
}
