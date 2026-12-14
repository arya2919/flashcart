package com.flashcart.catalog.repository;

import com.flashcart.catalog.domain.OutboxEventEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface OutboxEventRepository extends JpaRepository<OutboxEventEntity, UUID> {

    List<OutboxEventEntity> findByAggregateIdOrderByCreatedAtAscIdAsc(UUID aggregateId);

    long countByPublishedAtIsNull();

    @Query(
            value = "SELECT * FROM outbox_event "
                    + "WHERE published_at IS NULL "
                    + "ORDER BY created_at ASC, id ASC "
                    + "LIMIT :batchSize "
                    + "FOR UPDATE SKIP LOCKED",
            nativeQuery = true
    )
    List<OutboxEventEntity> claimUnpublishedBatch(@Param("batchSize") int batchSize);

    @Query("SELECT MIN(e.createdAt) FROM OutboxEventEntity e WHERE e.publishedAt IS NULL")
    Optional<Instant> findOldestUnpublishedCreatedAt();
}
