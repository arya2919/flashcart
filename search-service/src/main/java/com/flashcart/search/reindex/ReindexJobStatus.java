package com.flashcart.search.reindex;

import java.time.Instant;
import java.util.UUID;

public record ReindexJobStatus(
        UUID jobId,
        String idempotencyKey,
        String instanceId,
        ReindexState state,
        String phase,
        String sourceIndex,
        String targetIndex,
        long exportedCount,
        long indexedCount,
        long conflictCount,
        long reconciledCount,
        long catalogTotal,
        long targetTotal,
        long targetActive,
        long targetInactive,
        String errorMessage,
        Instant startedAt,
        Instant completedAt
) {
    public ReindexJobStatus withProgress(
            ReindexState newState,
            String newPhase,
            long newExported,
            long newIndexed,
            long newConflicts
    ) {
        return new ReindexJobStatus(
                jobId, idempotencyKey, instanceId, newState, newPhase, sourceIndex, targetIndex,
                newExported, newIndexed, newConflicts, reconciledCount,
                catalogTotal, targetTotal, targetActive, targetInactive,
                errorMessage, startedAt, completedAt
        );
    }

    public ReindexJobStatus withCompleted(
            long newExported,
            long newIndexed,
            long newConflicts,
            long newReconciled,
            long newCatalogTotal,
            long newTargetTotal,
            long newTargetActive,
            long newTargetInactive,
            Instant finishedAt
    ) {
        return new ReindexJobStatus(
                jobId, idempotencyKey, instanceId, ReindexState.COMPLETED, "COMPLETED", sourceIndex, targetIndex,
                newExported, newIndexed, newConflicts, newReconciled,
                newCatalogTotal, newTargetTotal, newTargetActive, newTargetInactive,
                null, startedAt, finishedAt
        );
    }

    public ReindexJobStatus withFailed(
            String failedPhase,
            long newExported,
            long newIndexed,
            long newConflicts,
            long newReconciled,
            String error,
            Instant finishedAt
    ) {
        return new ReindexJobStatus(
                jobId, idempotencyKey, instanceId, ReindexState.FAILED, failedPhase, sourceIndex, targetIndex,
                newExported, newIndexed, newConflicts, newReconciled,
                catalogTotal, targetTotal, targetActive, targetInactive,
                error, startedAt, finishedAt
        );
    }
}
