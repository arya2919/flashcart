package com.flashcart.search.index;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.ElasticsearchException;
import co.elastic.clients.elasticsearch._types.HealthStatus;
import co.elastic.clients.elasticsearch.cluster.HealthResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

import java.io.IOException;

@Component("elasticsearch")
public class ElasticsearchHealthIndicator implements HealthIndicator {

    private static final Logger log = LoggerFactory.getLogger(ElasticsearchHealthIndicator.class);

    private final ElasticsearchClient elasticsearchClient;

    public ElasticsearchHealthIndicator(ElasticsearchClient elasticsearchClient) {
        this.elasticsearchClient = elasticsearchClient;
    }

    @Override
    public Health health() {
        try {
            HealthResponse response = elasticsearchClient.cluster().health();
            HealthStatus status = response.status();
            Health.Builder builder = isHealthyStatus(status) ? Health.up() : Health.down();
            return builder
                    .withDetail("clusterName", response.clusterName())
                    .withDetail("status", status.jsonValue())
                    .withDetail("numberOfNodes", response.numberOfNodes())
                    .withDetail("activePrimaryShards", response.activePrimaryShards())
                    .build();
        } catch (IOException | RuntimeException ex) {
            log.debug("Elasticsearch health check failed: {}", ex.getMessage());
            return Health.down(ex).build();
        }
    }

    public boolean isHealthy() {
        try {
            HealthResponse response = elasticsearchClient.cluster().health();
            return isHealthyStatus(response.status());
        } catch (IOException | RuntimeException ex) {
            log.debug("Elasticsearch availability probe failed: {}", ex.getMessage());
            return false;
        }
    }

    static boolean isHealthyStatus(HealthStatus status) {
        return status == HealthStatus.Green || status == HealthStatus.Yellow;
    }
}
