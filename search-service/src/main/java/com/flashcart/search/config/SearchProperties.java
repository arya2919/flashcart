package com.flashcart.search.config;

import com.flashcart.common.event.catalog.CatalogEventContract;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.List;

@ConfigurationProperties(prefix = "flashcart.search")
public record SearchProperties(
        Elasticsearch elasticsearch,
        Index index,
        Bootstrap bootstrap,
        Kafka kafka,
        Query query,
        Admin admin,
        Catalog catalog,
        Reindex reindex
) {
    public SearchProperties {
        elasticsearch = elasticsearch != null ? elasticsearch : new Elasticsearch(null, 5000, 10000);
        index = index != null ? index : new Index(null, null, null, 1, 0, null);
        bootstrap = bootstrap != null ? bootstrap : new Bootstrap(true);
        kafka = kafka != null ? kafka : new Kafka(null, null, 3, 1, 5000, null, null);
        query = query != null ? query : new Query(20, 100, 10000, 3.0f, 150, 2);
        admin = admin != null ? admin : new Admin("");
        catalog = catalog != null ? catalog : new Catalog(null, "", 5000, 15000);
        reindex = reindex != null ? reindex : new Reindex(500, true, null, true);
    }

    public record Elasticsearch(
            String uris,
            int connectTimeoutMs,
            int socketTimeoutMs
    ) {
        public Elasticsearch {
            uris = (uris == null || uris.isBlank()) ? "http://127.0.0.1:9200" : uris;
            connectTimeoutMs = connectTimeoutMs > 0 ? connectTimeoutMs : 5000;
            socketTimeoutMs = socketTimeoutMs > 0 ? socketTimeoutMs : 10000;
        }
    }

    public record Index(
            String alias,
            String primaryIndex,
            List<String> writeIndices,
            int numberOfShards,
            int numberOfReplicas,
            String refreshInterval
    ) {
        public Index {
            alias = (alias == null || alias.isBlank()) ? "products" : alias;
            primaryIndex = (primaryIndex == null || primaryIndex.isBlank()) ? "products_v1" : primaryIndex;
            writeIndices = writeIndices == null
                    ? List.of()
                    : writeIndices.stream()
                            .filter(s -> s != null && !s.isBlank())
                            .map(String::trim)
                            .toList();
            numberOfShards = numberOfShards > 0 ? numberOfShards : 1;
            numberOfReplicas = Math.max(0, numberOfReplicas);
            refreshInterval = (refreshInterval == null || refreshInterval.isBlank()) ? "1s" : refreshInterval;
        }
    }

    public record Bootstrap(boolean enabled) {
    }

    public record Kafka(
            String topic,
            String dltTopic,
            int dltPartitions,
            int dltReplicas,
            long dltSendTimeoutMs,
            Retry retry,
            Recovery recovery
    ) {
        public Kafka {
            topic = (topic == null || topic.isBlank()) ? CatalogEventContract.TOPIC_PRODUCT_V1 : topic;
            dltTopic = (dltTopic == null || dltTopic.isBlank()) ? CatalogEventContract.TOPIC_PRODUCT_V1 + ".dlt" : dltTopic;
            dltPartitions = dltPartitions > 0 ? dltPartitions : 3;
            dltReplicas = dltReplicas > 0 ? dltReplicas : 1;
            dltSendTimeoutMs = dltSendTimeoutMs > 0 ? dltSendTimeoutMs : 5000L;
            retry = retry != null ? retry : new Retry(3, 500L, 2.0, 5000L);
            recovery = recovery != null ? recovery : new Recovery(true, 5000L);
        }
    }

    public record Retry(
            int maxRetries,
            long initialIntervalMs,
            double multiplier,
            long maxIntervalMs
    ) {
        public Retry {
            maxRetries = Math.max(0, maxRetries);
            initialIntervalMs = initialIntervalMs > 0 ? initialIntervalMs : 500L;
            multiplier = multiplier >= 1.0 ? multiplier : 2.0;
            maxIntervalMs = maxIntervalMs >= initialIntervalMs ? maxIntervalMs : initialIntervalMs;
        }
    }

    public record Recovery(
            boolean enabled,
            long probeIntervalMs
    ) {
        public Recovery {
            probeIntervalMs = probeIntervalMs > 0 ? probeIntervalMs : 5000L;
        }
    }

    public record Query(
            int defaultPageSize,
            int maxPageSize,
            int maxResultWindow,
            float nameBoost,
            int highlightFragmentSize,
            int highlightMaxFragments
    ) {
        public Query {
            defaultPageSize = defaultPageSize > 0 ? defaultPageSize : 20;
            maxPageSize = maxPageSize > 0 ? maxPageSize : 100;
            maxResultWindow = maxResultWindow > 0 ? maxResultWindow : 10000;
            nameBoost = nameBoost > 0.0f ? nameBoost : 3.0f;
            highlightFragmentSize = highlightFragmentSize > 0 ? highlightFragmentSize : 150;
            highlightMaxFragments = highlightMaxFragments > 0 ? highlightMaxFragments : 2;
        }
    }

    public record Admin(String token) {
        public Admin {
            token = token != null ? token.trim() : "";
        }
    }

    public record Catalog(
            String baseUrl,
            String internalToken,
            int connectTimeoutMs,
            int readTimeoutMs
    ) {
        public Catalog {
            baseUrl = (baseUrl == null || baseUrl.isBlank()) ? "http://127.0.0.1:8081" : baseUrl.trim();
            internalToken = internalToken != null ? internalToken.trim() : "";
            connectTimeoutMs = connectTimeoutMs > 0 ? connectTimeoutMs : 5000;
            readTimeoutMs = readTimeoutMs > 0 ? readTimeoutMs : 15000;
        }
    }

    public record Reindex(
            int batchSize,
            boolean disableRefreshDuringBackfill,
            String jobIndex,
            boolean singleInstanceEnforced
    ) {
        public Reindex {
            batchSize = (batchSize >= 1 && batchSize <= 1000) ? batchSize : 500;
            jobIndex = (jobIndex == null || jobIndex.isBlank()) ? ".flashcart_reindex_jobs" : jobIndex.trim();
        }
    }
}
