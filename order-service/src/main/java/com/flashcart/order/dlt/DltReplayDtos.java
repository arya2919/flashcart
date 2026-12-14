package com.flashcart.order.dlt;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public final class DltReplayDtos {

    private DltReplayDtos() {
    }

    public record DltReplayRequest(
            String dltTopic,
            Integer partition,
            Long fromOffset,
            Long toOffset,
            Integer maxRecords,
            Boolean dryRun,
            Integer rateLimitPerSecond,
            String reason
    ) {
    }

    public record DltReplayItemResponse(
            UUID id,
            String dltTopic,
            int partition,
            long offset,
            String targetTopic,
            String key,
            String messageId,
            int replayCount,
            String outcome,
            String detail,
            Instant processedAt
    ) {
    }

    public record DltReplayJobResponse(
            UUID jobId,
            String dltTopic,
            String actor,
            String reason,
            boolean dryRun,
            String status,
            Integer partitionFilter,
            Long fromOffset,
            Long toOffset,
            int maxRecords,
            int rateLimitPerSecond,
            int selectedCount,
            int replayedCount,
            int skippedCount,
            int failedCount,
            Instant startedAt,
            Instant completedAt,
            String errorMessage,
            List<DltReplayItemResponse> items
    ) {
    }
}
