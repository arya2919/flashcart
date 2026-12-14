package com.flashcart.search.index;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.HealthStatus;
import co.elastic.clients.elasticsearch.cluster.ElasticsearchClusterClient;
import co.elastic.clients.elasticsearch.cluster.HealthResponse;
import co.elastic.clients.elasticsearch.indices.ElasticsearchIndicesClient;
import com.flashcart.search.config.SearchProperties;
import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.health.Status;

import java.io.IOException;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class ElasticsearchIndexBootstrapperTest {

    @Test
    @SuppressWarnings("unchecked")
    void startupDoesNotFailWhenElasticsearchIsUnavailable() throws Exception {
        ElasticsearchClient esClient = mock(ElasticsearchClient.class);
        ElasticsearchIndicesClient indicesClient = mock(ElasticsearchIndicesClient.class);
        when(esClient.indices()).thenReturn(indicesClient);
        when(indicesClient.existsAlias(any(Function.class))).thenThrow(new IOException("Connection refused"));

        SearchProperties props = new SearchProperties(null, null, new SearchProperties.Bootstrap(true), null, null, null, null, null);
        ElasticsearchIndexBootstrapper bootstrapper = new ElasticsearchIndexBootstrapper(esClient, props);

        bootstrapper.start();

        assertThat(bootstrapper.isRunning()).isTrue();
        assertThat(bootstrapper.isReady()).isFalse();
    }

    @Test
    void healthIndicatorReportsUpForGreenAndSingleNodeYellowAndDownForRed() throws Exception {
        ElasticsearchClient esClient = mock(ElasticsearchClient.class);
        ElasticsearchClusterClient clusterClient = mock(ElasticsearchClusterClient.class);
        when(esClient.cluster()).thenReturn(clusterClient);

        HealthResponse yellow = mock(HealthResponse.class);
        when(yellow.status()).thenReturn(HealthStatus.Yellow);
        when(yellow.clusterName()).thenReturn("docker-cluster");
        when(yellow.numberOfNodes()).thenReturn(1);
        when(yellow.activePrimaryShards()).thenReturn(1);
        when(clusterClient.health()).thenReturn(yellow);

        ElasticsearchHealthIndicator indicator = new ElasticsearchHealthIndicator(esClient);
        assertThat(indicator.health().getStatus()).isEqualTo(Status.UP);
        assertThat(indicator.isHealthy()).isTrue();

        HealthResponse red = mock(HealthResponse.class);
        when(red.status()).thenReturn(HealthStatus.Red);
        when(red.clusterName()).thenReturn("docker-cluster");
        when(red.numberOfNodes()).thenReturn(1);
        when(red.activePrimaryShards()).thenReturn(0);
        when(clusterClient.health()).thenReturn(red);

        assertThat(indicator.health().getStatus()).isEqualTo(Status.DOWN);
        assertThat(indicator.isHealthy()).isFalse();
    }
}
