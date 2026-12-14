package com.flashcart.outbox;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Service-local persistence abstraction for reading and marking published rows in a service's
 * own {@code outbox_event} table.
 */
public interface OutboxStore {

    List<OutboxRecord> claimUnpublishedBatch(int batchSize);

    void markPublished(UUID eventId, Instant publishedAt);

    long countPending();

    Optional<Instant> findOldestPendingCreatedAt();
}
