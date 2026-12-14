package com.flashcart.search.reindex;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.ElasticsearchException;
import co.elastic.clients.elasticsearch._types.OpType;
import co.elastic.clients.elasticsearch._types.Refresh;
import co.elastic.clients.elasticsearch._types.SortOrder;
import co.elastic.clients.elasticsearch.core.GetResponse;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import co.elastic.clients.elasticsearch.core.search.Hit;
import com.flashcart.search.config.SearchProperties;
import org.elasticsearch.client.ResponseException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.StringReader;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Component
public class ReindexJobStore {

    private static final Logger log = LoggerFactory.getLogger(ReindexJobStore.class);
    private static final String LOCK_DOC_ID = "active-lock";

    private final ElasticsearchClient elasticsearchClient;
    private final SearchProperties properties;

    public ReindexJobStore(ElasticsearchClient elasticsearchClient, SearchProperties properties) {
        this.elasticsearchClient = elasticsearchClient;
        this.properties = properties;
    }

    public String jobIndexName() {
        return properties.reindex().jobIndex();
    }

    public synchronized void ensureJobIndexExists() throws IOException {
        String index = jobIndexName();
        boolean exists = elasticsearchClient.indices().exists(r -> r.index(index)).value();
        if (exists) {
            return;
        }
        String definition = """
                {
                  "settings": {
                    "number_of_shards": 1,
                    "number_of_replicas": 0
                  },
                  "mappings": {
                    "properties": {
                      "jobId":          { "type": "keyword" },
                      "idempotencyKey": { "type": "keyword" },
                      "instanceId":     { "type": "keyword" },
                      "state":          { "type": "keyword" },
                      "phase":          { "type": "keyword" },
                      "sourceIndex":    { "type": "keyword" },
                      "targetIndex":    { "type": "keyword" },
                      "exportedCount":  { "type": "long" },
                      "indexedCount":   { "type": "long" },
                      "conflictCount":  { "type": "long" },
                      "reconciledCount":{ "type": "long" },
                      "catalogTotal":   { "type": "long" },
                      "targetTotal":    { "type": "long" },
                      "targetActive":   { "type": "long" },
                      "targetInactive": { "type": "long" },
                      "errorMessage":   { "type": "keyword", "ignore_above": 1024 },
                      "startedAt":      { "type": "date", "format": "strict_date_optional_time||epoch_millis" },
                      "completedAt":    { "type": "date", "format": "strict_date_optional_time||epoch_millis" },
                      "acquiredAt":     { "type": "date", "format": "strict_date_optional_time||epoch_millis" }
                    }
                  }
                }
                """;
        try {
            elasticsearchClient.indices().create(r -> r.index(index).withJson(new StringReader(definition)));
            log.info("Created restart-safe reindex job state index '{}'", index);
        } catch (ElasticsearchException ex) {
            String type = ex.error() != null ? ex.error().type() : null;
            if (!"resource_already_exists_exception".equals(type)) {
                throw ex;
            }
        } catch (ResponseException ex) {
            if (ex.getMessage() == null || !ex.getMessage().contains("resource_already_exists_exception")) {
                throw ex;
            }
        }
    }

    public boolean tryAcquireLock(UUID jobId, String instanceId, String sourceIndex, String targetIndex) throws IOException {
        ensureJobIndexExists();
        ReindexLockDocument lockDoc = new ReindexLockDocument(
                jobId, instanceId, sourceIndex, targetIndex, Instant.now()
        );
        try {
            elasticsearchClient.index(r -> r
                    .index(jobIndexName())
                    .id(LOCK_DOC_ID)
                    .opType(OpType.Create)
                    .refresh(Refresh.True)
                    .document(lockDoc));
            return true;
        } catch (ElasticsearchException ex) {
            if (ex.status() == 409) {
                return false;
            }
            throw ex;
        } catch (ResponseException ex) {
            if (extractStatus(ex) == 409) {
                return false;
            }
            throw ex;
        }
    }

    public Optional<ReindexLockDocument> findActiveLock() throws IOException {
        if (!indexExists()) {
            return Optional.empty();
        }
        try {
            GetResponse<ReindexLockDocument> resp = elasticsearchClient.get(
                    r -> r.index(jobIndexName()).id(LOCK_DOC_ID),
                    ReindexLockDocument.class
            );
            return resp.found() ? Optional.ofNullable(resp.source()) : Optional.empty();
        } catch (ElasticsearchException ex) {
            if (ex.status() == 404) {
                return Optional.empty();
            }
            throw ex;
        } catch (ResponseException ex) {
            if (extractStatus(ex) == 404) {
                return Optional.empty();
            }
            throw ex;
        }
    }

    public void releaseLock(UUID expectedJobId, String expectedInstanceId) {
        try {
            if (!indexExists()) {
                return;
            }
            GetResponse<ReindexLockDocument> resp = elasticsearchClient.get(
                    r -> r.index(jobIndexName()).id(LOCK_DOC_ID),
                    ReindexLockDocument.class
            );
            if (!resp.found() || resp.source() == null) {
                return;
            }
            ReindexLockDocument current = resp.source();
            boolean jobMatches = expectedJobId == null || expectedJobId.equals(current.jobId());
            boolean instanceMatches = expectedInstanceId == null || expectedInstanceId.equals(current.instanceId());
            if (!jobMatches || !instanceMatches) {
                log.warn(
                        "Skipping lock release: active lock belongs to jobId={} instanceId={} (expected jobId={} instanceId={})",
                        current.jobId(), current.instanceId(), expectedJobId, expectedInstanceId
                );
                return;
            }
            elasticsearchClient.delete(r -> r
                    .index(jobIndexName())
                    .id(LOCK_DOC_ID)
                    .ifSeqNo(resp.seqNo())
                    .ifPrimaryTerm(resp.primaryTerm())
                    .refresh(Refresh.True));
        } catch (ElasticsearchException ex) {
            if (ex.status() != 404 && ex.status() != 409) {
                log.warn("Failed to release reindex lock for jobId={}: {}", expectedJobId, ex.getMessage());
            }
        } catch (ResponseException ex) {
            int status = extractStatus(ex);
            if (status != 404 && status != 409) {
                log.warn("Failed to release reindex lock for jobId={}: {}", expectedJobId, ex.getMessage());
            }
        } catch (IOException | RuntimeException ex) {
            log.warn("Failed to release reindex lock for jobId={}: {}", expectedJobId, ex.getMessage());
        }
    }

    public void recoverOrphanedJobOnStartup(String currentInstanceId, List<String> currentAliasTargets) throws IOException {
        if (!indexExists()) {
            return;
        }
        Optional<ReindexLockDocument> lockOpt = findActiveLock();
        if (lockOpt.isEmpty()) {
            return;
        }
        ReindexLockDocument lock = lockOpt.get();
        if (!properties.reindex().singleInstanceEnforced()) {
            log.warn(
                    "Active reindex lock found for jobId={} held by instanceId={}; single-instance recovery disabled",
                    lock.jobId(), lock.instanceId()
            );
            return;
        }
        if (currentInstanceId.equals(lock.instanceId())) {
            return;
        }

        boolean aliasAlreadySwitched = currentAliasTargets != null
                && lock.targetIndex() != null
                && currentAliasTargets.contains(lock.targetIndex());

        Optional<ReindexJobStatus> orphanedJob = findJob(lock.jobId());
        // Release stale lock atomically before updating terminal job state
        releaseLock(lock.jobId(), lock.instanceId());

        if (orphanedJob.isPresent()
                && (orphanedJob.get().state() == ReindexState.PENDING
                || orphanedJob.get().state() == ReindexState.RUNNING)) {
            ReindexJobStatus current = orphanedJob.get();
            if (aliasAlreadySwitched) {
                ReindexJobStatus recoveredCompleted = new ReindexJobStatus(
                        current.jobId(), current.idempotencyKey(), current.instanceId(),
                        ReindexState.COMPLETED, "RECOVERED_AFTER_ALIAS_SWITCH",
                        current.sourceIndex(), current.targetIndex(),
                        current.exportedCount(), current.indexedCount(), current.conflictCount(),
                        current.reconciledCount(), current.catalogTotal(), current.targetTotal(),
                        current.targetActive(), current.targetInactive(),
                        "Recovered after restart: alias had already switched atomically to " + lock.targetIndex(),
                        current.startedAt(), Instant.now()
                );
                saveJob(recoveredCompleted);
                log.warn(
                        "Recovered orphaned reindex jobId={} as COMPLETED (alias already switched to '{}')",
                        lock.jobId(), lock.targetIndex()
                );
            } else {
                ReindexJobStatus failed = current.withFailed(
                        "INTERRUPTED_BY_RESTART",
                        current.exportedCount(),
                        current.indexedCount(),
                        current.conflictCount(),
                        current.reconciledCount(),
                        "Reindex job interrupted by search-service restart; active alias preserved on " + lock.sourceIndex(),
                        Instant.now()
                );
                saveJob(failed);
                log.warn(
                        "Recovered orphaned reindex jobId={} as FAILED (active alias preserved on '{}')",
                        lock.jobId(), lock.sourceIndex()
                );
            }
        }
    }

    public void saveJob(ReindexJobStatus job) throws IOException {
        ensureJobIndexExists();
        elasticsearchClient.index(r -> r
                .index(jobIndexName())
                .id(job.jobId().toString())
                .refresh(Refresh.True)
                .document(job));
    }

    public Optional<ReindexJobStatus> findJob(UUID jobId) throws IOException {
        if (!indexExists()) {
            return Optional.empty();
        }
        try {
            GetResponse<ReindexJobStatus> resp = elasticsearchClient.get(
                    r -> r.index(jobIndexName()).id(jobId.toString()),
                    ReindexJobStatus.class
            );
            return resp.found() ? Optional.ofNullable(resp.source()) : Optional.empty();
        } catch (ElasticsearchException ex) {
            if (ex.status() == 404) {
                return Optional.empty();
            }
            throw ex;
        } catch (ResponseException ex) {
            if (extractStatus(ex) == 404) {
                return Optional.empty();
            }
            throw ex;
        }
    }

    public Optional<ReindexJobStatus> findLatestJob() throws IOException {
        if (!indexExists()) {
            return Optional.empty();
        }
        SearchResponse<ReindexJobStatus> response = elasticsearchClient.search(s -> s
                        .index(jobIndexName())
                        .size(1)
                        .query(q -> q.bool(b -> b
                                .must(m -> m.exists(e -> e.field("jobId")))
                                .must(m -> m.exists(e -> e.field("state")))))
                        .sort(so -> so.field(f -> f.field("startedAt").order(SortOrder.Desc))),
                ReindexJobStatus.class);

        List<Hit<ReindexJobStatus>> hits = response.hits().hits();
        if (hits.isEmpty()) {
            return Optional.empty();
        }
        return Optional.ofNullable(hits.getFirst().source());
    }

    public Optional<ReindexJobStatus> findByIdempotencyKey(String idempotencyKey) throws IOException {
        if (idempotencyKey == null || idempotencyKey.isBlank() || !indexExists()) {
            return Optional.empty();
        }
        SearchResponse<ReindexJobStatus> response = elasticsearchClient.search(s -> s
                        .index(jobIndexName())
                        .size(1)
                        .query(q -> q.term(t -> t.field("idempotencyKey").value(idempotencyKey.trim()))),
                ReindexJobStatus.class);

        List<Hit<ReindexJobStatus>> hits = response.hits().hits();
        if (hits.isEmpty()) {
            return Optional.empty();
        }
        return Optional.ofNullable(hits.getFirst().source());
    }

    private boolean indexExists() throws IOException {
        return elasticsearchClient.indices().exists(r -> r.index(jobIndexName())).value();
    }

    private int extractStatus(ResponseException ex) {
        return ex.getResponse() != null && ex.getResponse().getStatusLine() != null
                ? ex.getResponse().getStatusLine().getStatusCode()
                : 500;
    }
}
