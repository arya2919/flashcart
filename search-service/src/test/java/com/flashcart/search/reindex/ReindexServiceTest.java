package com.flashcart.search.reindex;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import com.flashcart.search.api.controller.AdminReindexController;
import com.flashcart.search.api.error.SearchException;
import com.flashcart.search.config.SearchProperties;
import com.flashcart.search.index.ElasticsearchIndexBootstrapper;
import com.flashcart.search.metrics.SearchReindexMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class ReindexServiceTest {

    @Test
    void adminControllerFailsClosedWhenTokenIsUnconfiguredOrInvalid() {
        ReindexService mockService = mock(ReindexService.class);
        SearchProperties emptyTokenProps = new SearchProperties(
                null, null, null, null, null, new SearchProperties.Admin(""), null, null
        );
        AdminReindexController failClosedController = new AdminReindexController(mockService, emptyTokenProps);

        assertThatThrownBy(() -> failClosedController.triggerReindex("any-token", null))
                .isInstanceOf(SearchException.class)
                .satisfies(ex -> assertThat(((SearchException) ex).getStatus()).isEqualTo(HttpStatus.UNAUTHORIZED))
                .hasMessageContaining("disabled");

        SearchProperties configuredProps = new SearchProperties(
                null, null, null, null, null, new SearchProperties.Admin("secret-admin-token"), null, null
        );
        AdminReindexController authController = new AdminReindexController(mockService, configuredProps);

        assertThatThrownBy(() -> authController.triggerReindex(null, null))
                .isInstanceOf(SearchException.class)
                .satisfies(ex -> assertThat(((SearchException) ex).getStatus()).isEqualTo(HttpStatus.UNAUTHORIZED));

        assertThatThrownBy(() -> authController.triggerReindex("wrong-token", null))
                .isInstanceOf(SearchException.class)
                .satisfies(ex -> assertThat(((SearchException) ex).getStatus()).isEqualTo(HttpStatus.UNAUTHORIZED));
    }

    @Test
    void rejectsConcurrentReindexWhenDistributedLockIsAlreadyHeld() throws Exception {
        ElasticsearchClient esClient = mock(ElasticsearchClient.class);
        ElasticsearchIndexBootstrapper bootstrapper = mock(ElasticsearchIndexBootstrapper.class);
        CatalogExportClient exportClient = mock(CatalogExportClient.class);
        ReindexJobStore jobStore = mock(ReindexJobStore.class);
        SearchProperties props = new SearchProperties(null, null, null, null, null, null, null, null);
        SearchReindexMetrics metrics = new SearchReindexMetrics(new SimpleMeterRegistry());

        UUID runningJobId = UUID.randomUUID();
        when(bootstrapper.resolveCurrentAliasTargets()).thenReturn(List.of("products_v1"));
        when(bootstrapper.resolveNextVersionedIndex()).thenReturn("products_v2");
        when(jobStore.tryAcquireLock(any(), anyString(), anyString(), anyString())).thenReturn(false);
        when(jobStore.findActiveLock()).thenReturn(Optional.of(
                new ReindexLockDocument(runningJobId, "other-instance", "products_v1", "products_v2", Instant.now())
        ));

        ReindexService service = new ReindexService(esClient, bootstrapper, exportClient, jobStore, props, metrics);

        assertThatThrownBy(() -> service.startReindex(null))
                .isInstanceOf(SearchException.class)
                .satisfies(ex -> {
                    SearchException searchEx = (SearchException) ex;
                    assertThat(searchEx.getStatus()).isEqualTo(HttpStatus.CONFLICT);
                    assertThat(searchEx.getErrorCode()).isEqualTo("REINDEX_ALREADY_RUNNING");
                })
                .hasMessageContaining(runningJobId.toString());
    }

    @Test
    void enforcesSingleInstanceReindexRestriction() {
        ElasticsearchClient esClient = mock(ElasticsearchClient.class);
        ElasticsearchIndexBootstrapper bootstrapper = mock(ElasticsearchIndexBootstrapper.class);
        CatalogExportClient exportClient = mock(CatalogExportClient.class);
        ReindexJobStore jobStore = mock(ReindexJobStore.class);
        SearchProperties multiInstanceProps = new SearchProperties(
                null, null, null, null, null, null, null,
                new SearchProperties.Reindex(500, true, ".flashcart_reindex_jobs", false)
        );
        SearchReindexMetrics metrics = new SearchReindexMetrics(new SimpleMeterRegistry());

        ReindexService service = new ReindexService(
                esClient, bootstrapper, exportClient, jobStore, multiInstanceProps, metrics
        );

        assertThatThrownBy(() -> service.startReindex(null))
                .isInstanceOf(SearchException.class)
                .satisfies(ex -> {
                    SearchException searchEx = (SearchException) ex;
                    assertThat(searchEx.getStatus()).isEqualTo(HttpStatus.CONFLICT);
                    assertThat(searchEx.getErrorCode()).isEqualTo("SINGLE_INSTANCE_REQUIRED");
                });
    }
}
