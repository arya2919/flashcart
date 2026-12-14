package com.flashcart.search.index;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.ElasticsearchException;
import co.elastic.clients.elasticsearch._types.VersionType;
import com.flashcart.search.consumer.NonRetryableEventException;
import com.flashcart.search.consumer.TransientIndexingException;
import com.flashcart.search.metrics.SearchIndexerMetrics;
import org.elasticsearch.client.ResponseException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.List;

@Component
public class ElasticsearchProductIndexWriter implements ProductIndexWriter {

    private static final Logger log = LoggerFactory.getLogger(ElasticsearchProductIndexWriter.class);

    private final ElasticsearchClient elasticsearchClient;
    private final ElasticsearchIndexBootstrapper bootstrapper;
    private final SearchIndexerMetrics metrics;

    public ElasticsearchProductIndexWriter(
            ElasticsearchClient elasticsearchClient,
            ElasticsearchIndexBootstrapper bootstrapper,
            SearchIndexerMetrics metrics
    ) {
        this.elasticsearchClient = elasticsearchClient;
        this.bootstrapper = bootstrapper;
        this.metrics = metrics;
    }

    @Override
    public WriteOutcome indexProduct(ProductDocument document, long externalVersion) {
        try {
            return bootstrapper.executeWithWriteTargets(targetIndices -> {
                if (targetIndices.isEmpty()) {
                    throw new TransientIndexingException("No active Elasticsearch write indices resolved");
                }
                boolean anyIndexed = false;
                for (String targetIndex : targetIndices) {
                    WriteOutcome targetOutcome = indexIntoSingleTarget(targetIndex, document, externalVersion);
                    if (targetOutcome == WriteOutcome.INDEXED) {
                        anyIndexed = true;
                    }
                }
                return anyIndexed ? WriteOutcome.INDEXED : WriteOutcome.STALE_OR_DUPLICATE;
            });
        } catch (IOException ex) {
            throw new TransientIndexingException("Failed to bootstrap/resolve Elasticsearch write indices", ex);
        } catch (ElasticsearchException ex) {
            throw classifyElasticsearchException("bootstrap", document.id().toString(), externalVersion, ex);
        }
    }

    private WriteOutcome indexIntoSingleTarget(String targetIndex, ProductDocument document, long externalVersion) {
        String documentId = document.id().toString();
        long startNanos = System.nanoTime();
        try {
            elasticsearchClient.index(req -> req
                    .index(targetIndex)
                    .id(documentId)
                    .version(externalVersion)
                    .versionType(VersionType.External)
                    .document(document));
            metrics.recordEsDuration(System.nanoTime() - startNanos);
            log.debug(
                    "Indexed product document index={} id={} status={} aggregateVersion={} esVersion={}",
                    targetIndex, documentId, document.status(), document.version(), externalVersion
            );
            return WriteOutcome.INDEXED;
        } catch (ElasticsearchException ex) {
            metrics.recordEsDuration(System.nanoTime() - startNanos);
            if (ex.status() == 409) {
                log.debug(
                        "Confirmed stale/duplicate version conflict index={} id={} aggregateVersion={} esVersion={}",
                        targetIndex, documentId, document.version(), externalVersion
                );
                return WriteOutcome.STALE_OR_DUPLICATE;
            }
            throw classifyElasticsearchException(targetIndex, documentId, externalVersion, ex);
        } catch (ResponseException ex) {
            metrics.recordEsDuration(System.nanoTime() - startNanos);
            int status = ex.getResponse() != null && ex.getResponse().getStatusLine() != null
                    ? ex.getResponse().getStatusLine().getStatusCode()
                    : 500;
            if (status == 409) {
                log.debug(
                        "Confirmed stale/duplicate version conflict (ResponseException 409) index={} id={} aggregateVersion={} esVersion={}",
                        targetIndex, documentId, document.version(), externalVersion
                );
                return WriteOutcome.STALE_OR_DUPLICATE;
            }
            if (status == 400) {
                throw new NonRetryableEventException(
                        "Elasticsearch rejected document with 400 index=" + targetIndex
                                + " id=" + documentId + " esVersion=" + externalVersion,
                        ex
                );
            }
            throw new TransientIndexingException(
                    "Transient Elasticsearch HTTP error status=" + status
                            + " index=" + targetIndex + " id=" + documentId,
                    ex
            );
        } catch (IOException ex) {
            metrics.recordEsDuration(System.nanoTime() - startNanos);
            throw new TransientIndexingException(
                    "Transient I/O error indexing product id=" + documentId + " into index=" + targetIndex,
                    ex
            );
        }
    }

    private RuntimeException classifyElasticsearchException(
            String targetIndex,
            String documentId,
            long externalVersion,
            ElasticsearchException ex
    ) {
        int status = ex.status();
        String errorType = ex.error() != null ? ex.error().type() : "unknown";
        if (status == 400) {
            return new NonRetryableEventException(
                    "Elasticsearch rejected document with 400 (" + errorType + ") index=" + targetIndex
                            + " id=" + documentId + " esVersion=" + externalVersion,
                    ex
            );
        }
        return new TransientIndexingException(
                "Transient Elasticsearch error status=" + status + " type=" + errorType
                        + " index=" + targetIndex + " id=" + documentId,
                ex
        );
    }
}
