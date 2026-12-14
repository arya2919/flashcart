package com.flashcart.search.index;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.ElasticsearchException;
import co.elastic.clients.elasticsearch.indices.AliasDefinition;
import co.elastic.clients.elasticsearch.indices.GetAliasResponse;
import co.elastic.clients.elasticsearch.indices.GetIndexResponse;
import co.elastic.clients.elasticsearch.indices.get_alias.IndexAliases;
import com.flashcart.search.config.SearchProperties;
import org.elasticsearch.client.ResponseException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.StringReader;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

@Component
public class ElasticsearchIndexBootstrapper implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(ElasticsearchIndexBootstrapper.class);

    private final ElasticsearchClient elasticsearchClient;
    private final SearchProperties properties;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final ReentrantReadWriteLock writeTargetLock = new ReentrantReadWriteLock();
    private volatile boolean ready = false;
    private volatile List<String> activeWriteIndices = List.of();

    public ElasticsearchIndexBootstrapper(
            ElasticsearchClient elasticsearchClient,
            SearchProperties properties
    ) {
        this.elasticsearchClient = elasticsearchClient;
        this.properties = properties;
    }

    @Override
    public void start() {
        running.set(true);
        if (!properties.bootstrap().enabled()) {
            log.info("Elasticsearch index bootstrap is disabled by configuration");
            return;
        }
        try {
            ensureIndexAndAliasReady();
        } catch (IOException | RuntimeException ex) {
            log.warn(
                    "Elasticsearch unavailable during startup bootstrap for alias='{}' index='{}'; "
                            + "service will stay up and retry bootstrap automatically when Elasticsearch recovers: {}",
                    properties.index().alias(),
                    properties.index().primaryIndex(),
                    ex.getMessage()
            );
        }
    }

    @Override
    public void stop() {
        running.set(false);
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    @Override
    public int getPhase() {
        // Run before Spring Kafka's KafkaListenerEndpointRegistry (Integer.MAX_VALUE - 100)
        return 0;
    }

    public boolean isReady() {
        return ready;
    }

    public List<String> resolveWriteIndices() throws IOException {
        if (!ready || activeWriteIndices.isEmpty()) {
            ensureIndexAndAliasReady();
        }
        return activeWriteIndices;
    }

    public <T> T executeWithWriteTargets(Function<List<String>, T> action) throws IOException {
        if (!ready || activeWriteIndices.isEmpty()) {
            ensureIndexAndAliasReady();
        }
        writeTargetLock.readLock().lock();
        try {
            return action.apply(activeWriteIndices);
        } finally {
            writeTargetLock.readLock().unlock();
        }
    }

    public void enableDualWrite(String sourceIndex, String targetIndex) {
        writeTargetLock.writeLock().lock();
        try {
            activeWriteIndices = List.of(sourceIndex, targetIndex);
            ready = true;
            log.info("Enabled coordinated Kafka dual-write targets={}", activeWriteIndices);
        } finally {
            writeTargetLock.writeLock().unlock();
        }
    }

    public void completeSwitchTo(String newPrimaryIndex) {
        writeTargetLock.writeLock().lock();
        try {
            activeWriteIndices = List.of(newPrimaryIndex);
            ready = true;
            log.info("Switched Kafka write target exclusively to {}", activeWriteIndices);
        } finally {
            writeTargetLock.writeLock().unlock();
        }
    }

    public void revertWriteTargetTo(String sourceIndex) {
        writeTargetLock.writeLock().lock();
        try {
            activeWriteIndices = List.of(sourceIndex);
            ready = true;
            log.warn("Reverted Kafka write target to {} after reindex failure", activeWriteIndices);
        } finally {
            writeTargetLock.writeLock().unlock();
        }
    }

    public synchronized void ensureIndexAndAliasReady() throws IOException {
        if (ready && !activeWriteIndices.isEmpty()) {
            return;
        }

        String aliasName = properties.index().alias();
        String primaryIndex = properties.index().primaryIndex();

        boolean aliasExists = elasticsearchClient.indices()
                .existsAlias(req -> req.name(aliasName))
                .value();

        List<String> aliasTargets;
        if (aliasExists) {
            aliasTargets = resolveExistingAliasTargets(aliasName);
            log.info(
                    "Preserving existing Elasticsearch alias '{}' -> {} (no overwrite)",
                    aliasName, aliasTargets
            );
        } else {
            ensurePrimaryIndexExists(primaryIndex);
            bindAliasToPrimaryIndex(aliasName, primaryIndex);
            aliasTargets = List.of(primaryIndex);
        }

        writeTargetLock.writeLock().lock();
        try {
            List<String> configuredWriteIndices = properties.index().writeIndices();
            if (!configuredWriteIndices.isEmpty()) {
                activeWriteIndices = List.copyOf(configuredWriteIndices);
            } else {
                activeWriteIndices = List.copyOf(aliasTargets);
            }
            ready = true;
        } finally {
            writeTargetLock.writeLock().unlock();
        }

        log.info(
                "Elasticsearch bootstrap ready: alias='{}' activeWriteIndices={}",
                aliasName, activeWriteIndices
        );
    }

    public synchronized void resetReadiness() {
        writeTargetLock.writeLock().lock();
        try {
            ready = false;
            activeWriteIndices = List.of();
        } finally {
            writeTargetLock.writeLock().unlock();
        }
    }

    public List<String> resolveCurrentAliasTargets() throws IOException {
        ensureIndexAndAliasReady();
        String aliasName = properties.index().alias();
        return resolveExistingAliasTargets(aliasName);
    }

    public String resolveNextVersionedIndex() throws IOException {
        String aliasName = properties.index().alias();
        Pattern versionPattern = Pattern.compile("^" + Pattern.quote(aliasName) + "_v(\\d+)$");
        int maxVersion = 0;

        try {
            GetIndexResponse response = elasticsearchClient.indices()
                    .get(req -> req.index(aliasName + "_v*"));
            for (String indexName : response.result().keySet()) {
                Matcher matcher = versionPattern.matcher(indexName);
                if (matcher.matches()) {
                    maxVersion = Math.max(maxVersion, Integer.parseInt(matcher.group(1)));
                }
            }
        } catch (ElasticsearchException ex) {
            if (ex.status() != 404) {
                throw ex;
            }
        } catch (ResponseException ex) {
            int status = ex.getResponse() != null && ex.getResponse().getStatusLine() != null
                    ? ex.getResponse().getStatusLine().getStatusCode()
                    : 500;
            if (status != 404) {
                throw ex;
            }
        }

        return aliasName + "_v" + (maxVersion + 1);
    }

    public void createVersionedIndex(String indexName, String refreshIntervalOverride) throws IOException {
        String effectiveRefresh = (refreshIntervalOverride == null || refreshIntervalOverride.isBlank())
                ? properties.index().refreshInterval()
                : refreshIntervalOverride;
        String indexDefinitionJson = buildIndexDefinitionJson(effectiveRefresh);
        try {
            elasticsearchClient.indices().create(req -> req
                    .index(indexName)
                    .withJson(new StringReader(indexDefinitionJson)));
            log.info(
                    "Created Elasticsearch index '{}' with strict mappings (shards={}, replicas={}, refreshInterval={})",
                    indexName,
                    properties.index().numberOfShards(),
                    properties.index().numberOfReplicas(),
                    effectiveRefresh
            );
        } catch (ElasticsearchException ex) {
            String errorType = ex.error() != null ? ex.error().type() : null;
            if ("resource_already_exists_exception".equals(errorType)) {
                log.info("Elasticsearch index '{}' already exists", indexName);
                return;
            }
            throw ex;
        } catch (ResponseException ex) {
            if (ex.getMessage() != null && ex.getMessage().contains("resource_already_exists_exception")) {
                log.info("Elasticsearch index '{}' already exists", indexName);
                return;
            }
            throw ex;
        }
    }

    private void ensurePrimaryIndexExists(String primaryIndex) throws IOException {
        boolean indexExists = elasticsearchClient.indices()
                .exists(req -> req.index(primaryIndex))
                .value();
        if (indexExists) {
            log.info("Elasticsearch index '{}' already exists", primaryIndex);
            return;
        }
        createVersionedIndex(primaryIndex, properties.index().refreshInterval());
    }

    private void bindAliasToPrimaryIndex(String aliasName, String primaryIndex) throws IOException {
        elasticsearchClient.indices().updateAliases(req -> req
                .actions(action -> action.add(add -> add
                        .index(primaryIndex)
                        .alias(aliasName)
                        .isWriteIndex(true))));
        log.info("Bound Elasticsearch alias '{}' -> '{}'", aliasName, primaryIndex);
    }

    private List<String> resolveExistingAliasTargets(String aliasName) throws IOException {
        GetAliasResponse response = elasticsearchClient.indices().getAlias(req -> req.name(aliasName));
        List<String> explicitWriteTargets = new ArrayList<>();
        List<String> allTargets = new ArrayList<>();

        for (Map.Entry<String, IndexAliases> entry : response.result().entrySet()) {
            String indexName = entry.getKey();
            allTargets.add(indexName);
            Map<String, AliasDefinition> aliases = entry.getValue().aliases();
            AliasDefinition def = aliases != null ? aliases.get(aliasName) : null;
            if (def != null && Boolean.TRUE.equals(def.isWriteIndex())) {
                explicitWriteTargets.add(indexName);
            }
        }

        if (!explicitWriteTargets.isEmpty()) {
            return explicitWriteTargets;
        }
        return allTargets;
    }

    String buildIndexDefinitionJson() {
        return buildIndexDefinitionJson(properties.index().refreshInterval());
    }

    String buildIndexDefinitionJson(String refreshInterval) {
        return """
                {
                  "settings": {
                    "number_of_shards": %d,
                    "number_of_replicas": %d,
                    "refresh_interval": "%s",
                    "analysis": {
                      "normalizer": {
                        "sku_normalizer": {
                          "type": "custom",
                          "filter": ["lowercase", "asciifolding"]
                        }
                      },
                      "analyzer": {
                        "product_text_analyzer": {
                          "type": "custom",
                          "tokenizer": "standard",
                          "filter": ["lowercase", "asciifolding", "porter_stem"]
                        }
                      }
                    }
                  },
                  "mappings": {
                    "dynamic": "strict",
                    "properties": {
                      "id":          { "type": "keyword" },
                      "sku":         { "type": "keyword", "normalizer": "sku_normalizer" },
                      "name": {
                        "type": "text",
                        "analyzer": "product_text_analyzer",
                        "fields": {
                          "keyword": {
                            "type": "keyword",
                            "ignore_above": 256,
                            "normalizer": "sku_normalizer"
                          }
                        }
                      },
                      "description": { "type": "text", "analyzer": "product_text_analyzer" },
                      "priceCents":  { "type": "long" },
                      "currency":    { "type": "keyword" },
                      "categoryId":  { "type": "keyword" },
                      "status":      { "type": "keyword" },
                      "version":     { "type": "long" },
                      "createdAt":   { "type": "date", "format": "strict_date_optional_time||epoch_millis" },
                      "updatedAt":   { "type": "date", "format": "strict_date_optional_time||epoch_millis" }
                    }
                  }
                }
                """.formatted(
                properties.index().numberOfShards(),
                properties.index().numberOfReplicas(),
                refreshInterval
        );
    }
}
