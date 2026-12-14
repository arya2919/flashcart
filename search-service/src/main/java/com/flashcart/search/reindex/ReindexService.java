package com.flashcart.search.reindex;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.VersionType;
import co.elastic.clients.elasticsearch.core.BulkRequest;
import co.elastic.clients.elasticsearch.core.BulkResponse;
import co.elastic.clients.elasticsearch.core.MgetResponse;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import co.elastic.clients.elasticsearch.core.bulk.BulkResponseItem;
import co.elastic.clients.elasticsearch.core.mget.MultiGetResponseItem;
import com.flashcart.search.api.error.SearchException;
import com.flashcart.search.config.SearchProperties;
import com.flashcart.search.index.ElasticsearchIndexBootstrapper;
import com.flashcart.search.index.ProductDocument;
import com.flashcart.search.metrics.SearchReindexMetrics;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.StringReader;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

@Service
public class ReindexService {

    private static final Logger log = LoggerFactory.getLogger(ReindexService.class);

    private final ElasticsearchClient elasticsearchClient;
    private final ElasticsearchIndexBootstrapper bootstrapper;
    private final CatalogExportClient catalogExportClient;
    private final ReindexJobStore jobStore;
    private final SearchProperties properties;
    private final SearchReindexMetrics metrics;
    private final String instanceId = "search-" + UUID.randomUUID();
    private final AtomicReference<UUID> localActiveJobId = new AtomicReference<>();
    private final ExecutorService reindexExecutor = Executors.newSingleThreadExecutor(r -> {
        Thread thread = new Thread(r, "search-reindex-worker");
        thread.setDaemon(true);
        return thread;
    });

    public ReindexService(
            ElasticsearchClient elasticsearchClient,
            ElasticsearchIndexBootstrapper bootstrapper,
            CatalogExportClient catalogExportClient,
            ReindexJobStore jobStore,
            SearchProperties properties,
            SearchReindexMetrics metrics
    ) {
        this.elasticsearchClient = elasticsearchClient;
        this.bootstrapper = bootstrapper;
        this.catalogExportClient = catalogExportClient;
        this.jobStore = jobStore;
        this.properties = properties;
        this.metrics = metrics;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void onApplicationReady() {
        if (!properties.bootstrap().enabled()) {
            return;
        }
        try {
            List<String> currentAliasTargets = bootstrapper.resolveCurrentAliasTargets();
            jobStore.recoverOrphanedJobOnStartup(instanceId, currentAliasTargets);
        } catch (IOException | RuntimeException ex) {
            log.warn("Could not check orphaned reindex locks on startup: {}", ex.getMessage());
        }
    }

    @PreDestroy
    public void shutdown() {
        reindexExecutor.shutdownNow();
    }

    public ReindexJobStatus startReindex(String rawIdempotencyKey) {
        if (!properties.reindex().singleInstanceEnforced()) {
            metrics.recordJobOutcome("rejected", -1L);
            throw new SearchException(
                    HttpStatus.CONFLICT,
                    "SINGLE_INSTANCE_REQUIRED",
                    "In-process dual-write reindex requires flashcart.search.reindex.single-instance-enforced=true; "
                            + "multi-instance deployments must coordinate dual-writes externally"
            );
        }

        String idempotencyKey = (rawIdempotencyKey == null || rawIdempotencyKey.isBlank())
                ? null
                : rawIdempotencyKey.trim();

        try {
            if (idempotencyKey != null) {
                Optional<ReindexJobStatus> existing = jobStore.findByIdempotencyKey(idempotencyKey);
                if (existing.isPresent()) {
                    return existing.get();
                }
            }
        } catch (IOException ex) {
            throw new SearchException(
                    HttpStatus.SERVICE_UNAVAILABLE,
                    "SEARCH_UNAVAILABLE",
                    "Unable to check reindex idempotency state in Elasticsearch",
                    ex
            );
        }

        UUID jobId = UUID.randomUUID();
        if (!localActiveJobId.compareAndSet(null, jobId)) {
            metrics.recordJobOutcome("rejected", -1L);
            throw new SearchException(
                    HttpStatus.CONFLICT,
                    "REINDEX_ALREADY_RUNNING",
                    "A reindex job is already running (jobId=" + localActiveJobId.get() + ")"
            );
        }

        boolean lockAcquired = false;
        String sourceIndex = null;
        String targetIndex = null;
        boolean dualWriteEnabled = false;

        try {
            List<String> currentAliasTargets = bootstrapper.resolveCurrentAliasTargets();
            if (currentAliasTargets.isEmpty()) {
                throw new IllegalStateException("No active index found behind alias '" + properties.index().alias() + "'");
            }
            sourceIndex = currentAliasTargets.getFirst();
            targetIndex = bootstrapper.resolveNextVersionedIndex();

            lockAcquired = jobStore.tryAcquireLock(jobId, instanceId, sourceIndex, targetIndex);
            if (!lockAcquired) {
                Optional<ReindexLockDocument> holder = jobStore.findActiveLock();
                String detail = holder.map(h -> "A reindex job is already running (jobId=" + h.jobId()
                                + ", instanceId=" + h.instanceId() + ")")
                        .orElse("A reindex job is already running");
                metrics.recordJobOutcome("rejected", -1L);
                throw new SearchException(HttpStatus.CONFLICT, "REINDEX_ALREADY_RUNNING", detail);
            }

            String initialRefresh = properties.reindex().disableRefreshDuringBackfill()
                    ? "-1"
                    : properties.index().refreshInterval();
            bootstrapper.createVersionedIndex(targetIndex, initialRefresh);

            // Enable dual-write under writeTargetLock.writeLock() BEFORE starting backfill
            // so zero in-flight Kafka events can slip through writing only to sourceIndex.
            bootstrapper.enableDualWrite(sourceIndex, targetIndex);
            dualWriteEnabled = true;

            ReindexJobStatus initialStatus = new ReindexJobStatus(
                    jobId,
                    idempotencyKey,
                    instanceId,
                    ReindexState.RUNNING,
                    "BACKFILLING",
                    sourceIndex,
                    targetIndex,
                    0L, 0L, 0L, 0L,
                    0L, 0L, 0L, 0L,
                    null,
                    Instant.now(),
                    null
            );
            jobStore.saveJob(initialStatus);

            final String finalSource = sourceIndex;
            final String finalTarget = targetIndex;
            reindexExecutor.submit(() -> executeReindex(initialStatus, finalSource, finalTarget));

            return initialStatus;
        } catch (SearchException ex) {
            cleanupFailedStart(jobId, lockAcquired, dualWriteEnabled, sourceIndex);
            throw ex;
        } catch (IOException | RuntimeException ex) {
            cleanupFailedStart(jobId, lockAcquired, dualWriteEnabled, sourceIndex);
            throw new SearchException(
                    HttpStatus.SERVICE_UNAVAILABLE,
                    "REINDEX_START_FAILED",
                    "Failed to start reindex job: " + ex.getMessage(),
                    ex
            );
        }
    }

    public ReindexJobStatus getJobStatus(UUID jobId) {
        try {
            return jobStore.findJob(jobId)
                    .orElseThrow(() -> new SearchException(
                            HttpStatus.NOT_FOUND,
                            "REINDEX_JOB_NOT_FOUND",
                            "Reindex job not found: " + jobId
                    ));
        } catch (IOException ex) {
            throw new SearchException(
                    HttpStatus.SERVICE_UNAVAILABLE,
                    "SEARCH_UNAVAILABLE",
                    "Unable to read reindex job status from Elasticsearch",
                    ex
            );
        }
    }

    public ReindexJobStatus getLatestJobStatus() {
        try {
            return jobStore.findLatestJob()
                    .orElseThrow(() -> new SearchException(
                            HttpStatus.NOT_FOUND,
                            "REINDEX_JOB_NOT_FOUND",
                            "No reindex jobs have been executed yet"
                    ));
        } catch (IOException ex) {
            throw new SearchException(
                    HttpStatus.SERVICE_UNAVAILABLE,
                    "SEARCH_UNAVAILABLE",
                    "Unable to read latest reindex job status from Elasticsearch",
                    ex
            );
        }
    }

    private void executeReindex(ReindexJobStatus job, String sourceIndex, String targetIndex) {
        long startNanos = System.nanoTime();
        String currentPhase = "BACKFILLING";
        long exportedCount = 0L;
        long indexedCount = 0L;
        long conflictCount = 0L;
        long reconciledCount = 0L;
        boolean aliasSwitched = false;

        try {
            int batchSize = properties.reindex().batchSize();

            // 1. Keyset-paginated backfill from catalog-service with strict external versioning
            UUID afterId = null;
            while (true) {
                CatalogExportBatch batch = catalogExportClient.exportBatch(afterId, batchSize);
                if (batch == null || batch.items() == null || batch.items().isEmpty()) {
                    break;
                }
                BulkBatchResult result = bulkIndexBatch(targetIndex, batch.items());
                exportedCount += batch.items().size();
                indexedCount += result.indexed();
                conflictCount += result.conflicts();

                job = job.withProgress(ReindexState.RUNNING, currentPhase, exportedCount, indexedCount, conflictCount);
                jobStore.saveJob(job);

                if (!batch.hasMore() || batch.nextAfterId() == null) {
                    break;
                }
                afterId = batch.nextAfterId();
            }

            metrics.recordDocuments("indexed", indexedCount);
            metrics.recordDocuments("conflict", conflictCount);

            // 2. Restore refresh_interval and explicitly refresh targetIndex
            currentPhase = "REFRESHING";
            restoreRefreshIntervalAndRefresh(targetIndex);

            // 3. Reconcile IDs, versions, and statuses at consistency boundary (not counts alone!)
            currentPhase = "RECONCILING";
            job = job.withProgress(ReindexState.RUNNING, currentPhase, exportedCount, indexedCount, conflictCount);
            jobStore.saveJob(job);

            reconciledCount = reconcileIdsVersionsAndStatuses(targetIndex, batchSize);

            CatalogExportCounts catalogCounts = catalogExportClient.fetchCounts();
            if (catalogCounts == null) {
                throw new IllegalStateException("Catalog export counts response was null");
            }
            long targetTotal = countDocs(targetIndex, null);
            long targetActive = countDocs(targetIndex, "ACTIVE");
            long targetInactive = countDocs(targetIndex, "INACTIVE");

            if (targetTotal < reconciledCount || targetActive + targetInactive != targetTotal) {
                throw new IllegalStateException(
                        "Consistency verification failed on " + targetIndex
                                + ": reconciledCount=" + reconciledCount
                                + ", targetTotal=" + targetTotal
                                + ", targetActive=" + targetActive
                                + ", targetInactive=" + targetInactive
                );
            }

            // 4. Atomic alias switch WHILE dual-write is still active (zero lost in-flight events)
            currentPhase = "SWITCHING_ALIAS";
            switchAliasAtomically(targetIndex);
            aliasSwitched = true;

            // 5. Cut over Kafka write target exclusively to targetIndex (preserve sourceIndex for rollback)
            bootstrapper.completeSwitchTo(targetIndex);

            // Release lock atomically BEFORE persisting terminal COMPLETED state so immediate follow-up
            // POST /admin/reindex calls after observing COMPLETED never see a stale lock.
            jobStore.releaseLock(job.jobId(), instanceId);
            localActiveJobId.compareAndSet(job.jobId(), null);

            ReindexJobStatus completed = job.withCompleted(
                    exportedCount,
                    indexedCount,
                    conflictCount,
                    reconciledCount,
                    catalogCounts.total(),
                    targetTotal,
                    targetActive,
                    targetInactive,
                    Instant.now()
            );
            jobStore.saveJob(completed);
            metrics.recordJobOutcome("completed", System.nanoTime() - startNanos);
            log.info(
                    "Reindex jobId={} COMPLETED: {} -> {} (exported={}, indexed={}, conflicts={}, reconciled={}, targetTotal={}, active={}, inactive={})",
                    job.jobId(), sourceIndex, targetIndex, exportedCount, indexedCount, conflictCount,
                    reconciledCount, targetTotal, targetActive, targetInactive
            );
        } catch (Exception ex) {
            log.error(
                    "Reindex jobId={} FAILED during phase={} ({} -> {}): {}",
                    job.jobId(), currentPhase, sourceIndex, targetIndex, ex.getMessage(), ex
            );
            if (!aliasSwitched) {
                // Preserve active alias on sourceIndex and revert Kafka dual-write cleanly
                bootstrapper.revertWriteTargetTo(sourceIndex);
            }
            // Release lock atomically BEFORE persisting terminal FAILED state so operators can retry immediately
            jobStore.releaseLock(job.jobId(), instanceId);
            localActiveJobId.compareAndSet(job.jobId(), null);

            ReindexJobStatus failed = job.withFailed(
                    currentPhase,
                    exportedCount,
                    indexedCount,
                    conflictCount,
                    reconciledCount,
                    ex.getMessage(),
                    Instant.now()
            );
            try {
                jobStore.saveJob(failed);
            } catch (IOException saveEx) {
                log.error("Failed to persist FAILED reindex job status for jobId={}", job.jobId(), saveEx);
            }
            metrics.recordJobOutcome("failed", System.nanoTime() - startNanos);
        } finally {
            jobStore.releaseLock(job.jobId(), instanceId);
            localActiveJobId.compareAndSet(job.jobId(), null);
        }
    }

    private BulkBatchResult bulkIndexBatch(String targetIndex, List<CatalogExportItem> items) throws IOException {
        BulkRequest.Builder bulkBuilder = new BulkRequest.Builder();
        for (CatalogExportItem item : items) {
            if (item.version() < 0L || item.version() == Long.MAX_VALUE) {
                throw new IllegalStateException(
                        "Invalid exported version=" + item.version() + " for productId=" + item.id()
                );
            }
            ProductDocument doc = item.toDocument();
            long esVersion = item.version() + 1L;
            bulkBuilder.operations(op -> op.index(idx -> idx
                    .index(targetIndex)
                    .id(item.id().toString())
                    .version(esVersion)
                    .versionType(VersionType.External)
                    .document(doc)));
        }

        BulkResponse response = elasticsearchClient.bulk(bulkBuilder.build());
        if (response.items().size() != items.size()) {
            throw new IllegalStateException(
                    "Bulk response item count mismatch: expected=" + items.size() + " actual=" + response.items().size()
            );
        }

        long indexed = 0L;
        long conflicts = 0L;
        for (BulkResponseItem item : response.items()) {
            int status = item.status();
            if (status == 200 || status == 201) {
                indexed++;
            } else if (status == 409) {
                conflicts++;
            } else {
                String reason = item.error() != null ? item.error().reason() : "unknown";
                String type = item.error() != null ? item.error().type() : "unknown";
                throw new IllegalStateException(
                        "Bulk index failed for id=" + item.id()
                                + " status=" + status + " type=" + type + " reason=" + reason
                );
            }
        }
        return new BulkBatchResult(indexed, conflicts);
    }

    private long reconcileIdsVersionsAndStatuses(String targetIndex, int batchSize) throws IOException {
        long reconciled = 0L;
        UUID afterId = null;

        while (true) {
            CatalogExportBatch batch = catalogExportClient.exportBatch(afterId, batchSize);
            if (batch == null || batch.items() == null || batch.items().isEmpty()) {
                break;
            }

            List<String> ids = batch.items().stream().map(i -> i.id().toString()).toList();
            MgetResponse<ProductDocument> mget = elasticsearchClient.mget(
                    m -> m.index(targetIndex).ids(ids),
                    ProductDocument.class
            );

            Map<String, MultiGetResponseItem<ProductDocument>> byId = new HashMap<>(ids.size() * 2);
            for (MultiGetResponseItem<ProductDocument> item : mget.docs()) {
                if (item.isResult()) {
                    byId.put(item.result().id(), item);
                } else if (item.isFailure()) {
                    throw new IllegalStateException(
                            "Reconciliation mget failure for id=" + item.failure().id()
                                    + ": " + item.failure().error().reason()
                    );
                }
            }

            for (CatalogExportItem expected : batch.items()) {
                String idStr = expected.id().toString();
                MultiGetResponseItem<ProductDocument> actualItem = byId.get(idStr);
                if (actualItem == null || !actualItem.isResult() || !actualItem.result().found()
                        || actualItem.result().source() == null) {
                    throw new IllegalStateException(
                            "Reconciliation failed: product id=" + idStr + " missing from " + targetIndex
                    );
                }

                ProductDocument actualDoc = actualItem.result().source();
                Long actualMetaVersion = actualItem.result().version();
                long expectedMetaVersion = expected.version() + 1L;

                if (actualDoc.version() < expected.version()
                        || (actualMetaVersion != null && actualMetaVersion < expectedMetaVersion)) {
                    throw new IllegalStateException(
                            "Reconciliation failed for id=" + idStr
                                    + ": stale version in " + targetIndex
                                    + " (actualVersion=" + actualDoc.version()
                                    + ", expectedAtLeast=" + expected.version() + ")"
                    );
                }
                if (actualDoc.version() == expected.version()
                        && !expected.status().equalsIgnoreCase(actualDoc.status())) {
                    throw new IllegalStateException(
                            "Reconciliation failed for id=" + idStr
                                    + ": status mismatch at version=" + expected.version()
                                    + " (actualStatus=" + actualDoc.status()
                                    + ", expectedStatus=" + expected.status() + ")"
                    );
                }
                reconciled++;
            }

            if (!batch.hasMore() || batch.nextAfterId() == null) {
                break;
            }
            afterId = batch.nextAfterId();
        }
        return reconciled;
    }

    private void restoreRefreshIntervalAndRefresh(String targetIndex) throws IOException {
        if (properties.reindex().disableRefreshDuringBackfill()) {
            String settingsJson = "{\"index\":{\"refresh_interval\":\"" + properties.index().refreshInterval() + "\"}}";
            elasticsearchClient.indices().putSettings(req -> req
                    .index(targetIndex)
                    .withJson(new StringReader(settingsJson)));
        }
        elasticsearchClient.indices().refresh(r -> r.index(targetIndex));
    }

    private long countDocs(String indexName, String status) throws IOException {
        SearchResponse<ProductDocument> response = elasticsearchClient.search(s -> s
                        .index(indexName)
                        .size(0)
                        .trackTotalHits(t -> t.enabled(true))
                        .query(q -> {
                            if (status == null) {
                                return q.matchAll(ma -> ma);
                            }
                            return q.term(t -> t.field("status").value(status));
                        }),
                ProductDocument.class);
        return response.hits().total() != null ? response.hits().total().value() : 0L;
    }

    private void switchAliasAtomically(String targetIndex) throws IOException {
        String aliasName = properties.index().alias();
        List<String> currentTargets = bootstrapper.resolveCurrentAliasTargets();

        elasticsearchClient.indices().updateAliases(req -> {
            for (String existingIndex : currentTargets) {
                if (!existingIndex.equals(targetIndex)) {
                    req.actions(a -> a.remove(rm -> rm.index(existingIndex).alias(aliasName)));
                }
            }
            req.actions(a -> a.add(ad -> ad.index(targetIndex).alias(aliasName).isWriteIndex(true)));
            return req;
        });
        log.info("Atomically switched alias '{}' from {} to '{}'", aliasName, currentTargets, targetIndex);
    }

    private void cleanupFailedStart(UUID jobId, boolean lockAcquired, boolean dualWriteEnabled, String sourceIndex) {
        if (dualWriteEnabled && sourceIndex != null) {
            bootstrapper.revertWriteTargetTo(sourceIndex);
        }
        if (lockAcquired) {
            jobStore.releaseLock(jobId, instanceId);
        }
        localActiveJobId.compareAndSet(jobId, null);
    }

    private record BulkBatchResult(long indexed, long conflicts) {
    }
}
