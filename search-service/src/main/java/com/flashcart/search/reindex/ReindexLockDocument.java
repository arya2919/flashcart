package com.flashcart.search.reindex;

import java.time.Instant;
import java.util.UUID;

public record ReindexLockDocument(
        UUID jobId,
        String instanceId,
        String sourceIndex,
        String targetIndex,
        Instant acquiredAt
) {
}
