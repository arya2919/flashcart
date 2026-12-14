package com.flashcart.search.service;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch.core.SearchRequest;
import com.flashcart.search.api.dto.SearchQueryParams;
import com.flashcart.search.api.dto.SearchSort;
import com.flashcart.search.api.error.SearchException;
import com.flashcart.search.config.SearchProperties;
import com.flashcart.search.index.ProductDocument;
import com.flashcart.search.metrics.SearchQueryMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;

import java.io.IOException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class ProductSearchServiceTest {

    private ElasticsearchClient elasticsearchClient;
    private SimpleMeterRegistry meterRegistry;
    private ProductSearchService service;

    @BeforeEach
    void setUp() {
        elasticsearchClient = mock(ElasticsearchClient.class);
        meterRegistry = new SimpleMeterRegistry();
        SearchProperties properties = new SearchProperties(null, null, null, null, null, null, null, null);
        SearchQueryMetrics metrics = new SearchQueryMetrics(meterRegistry);
        service = new ProductSearchService(elasticsearchClient, properties, metrics);
    }

    @Test
    void validatesCurrencyRequiredForPriceFilteringAndSorting() {
        assertThatThrownBy(() -> service.validateAndNormalize(null, null, null, 1000L, null, 0, 20, null))
                .isInstanceOf(SearchException.class)
                .satisfies(ex -> assertThat(((SearchException) ex).getStatus()).isEqualTo(HttpStatus.BAD_REQUEST))
                .hasMessageContaining("currency is required");

        assertThatThrownBy(() -> service.validateAndNormalize(null, null, null, null, 5000L, 0, 20, null))
                .isInstanceOf(SearchException.class)
                .hasMessageContaining("currency is required");

        assertThatThrownBy(() -> service.validateAndNormalize("keyboard", null, null, null, null, 0, 20, "price_asc"))
                .isInstanceOf(SearchException.class)
                .hasMessageContaining("currency is required");

        assertThatThrownBy(() -> service.validateAndNormalize("keyboard", null, "  ", null, null, 0, 20, "price_desc"))
                .isInstanceOf(SearchException.class)
                .hasMessageContaining("currency is required");
    }

    @Test
    void validatesPriceBoundsCurrencyFormatAndSortValues() {
        assertThatThrownBy(() -> service.validateAndNormalize(null, null, "USD", -1L, null, 0, 20, null))
                .isInstanceOf(SearchException.class)
                .hasMessageContaining("minPrice");

        assertThatThrownBy(() -> service.validateAndNormalize(null, null, "USD", null, -5L, 0, 20, null))
                .isInstanceOf(SearchException.class)
                .hasMessageContaining("maxPrice");

        assertThatThrownBy(() -> service.validateAndNormalize(null, null, "USD", 5000L, 2000L, 0, 20, null))
                .isInstanceOf(SearchException.class)
                .hasMessageContaining("minPrice must be <= maxPrice");

        assertThatThrownBy(() -> service.validateAndNormalize(null, null, "US", null, null, 0, 20, null))
                .isInstanceOf(SearchException.class)
                .hasMessageContaining("ISO-4217");

        assertThatThrownBy(() -> service.validateAndNormalize(null, null, "USD", null, null, 0, 20, "name_asc"))
                .isInstanceOf(SearchException.class)
                .hasMessageContaining("Unsupported sort");
    }

    @Test
    void validatesPageSizeCapAndPaginationDepthLimit() {
        assertThatThrownBy(() -> service.validateAndNormalize(null, null, null, null, null, -1, 20, null))
                .isInstanceOf(SearchException.class)
                .hasMessageContaining("page must be >= 0");

        assertThatThrownBy(() -> service.validateAndNormalize(null, null, null, null, null, 0, 0, null))
                .isInstanceOf(SearchException.class)
                .hasMessageContaining("size must be between 1 and 100");

        assertThatThrownBy(() -> service.validateAndNormalize(null, null, null, null, null, 0, 101, null))
                .isInstanceOf(SearchException.class)
                .hasMessageContaining("size must be between 1 and 100");

        // (100 + 1) * 100 = 10100 > 10000 -> rejected
        assertThatThrownBy(() -> service.validateAndNormalize(null, null, null, null, null, 100, 100, null))
                .isInstanceOf(SearchException.class)
                .hasMessageContaining("Pagination depth");

        // (99 + 1) * 100 = 10000 -> boundary allowed
        SearchQueryParams boundary = service.validateAndNormalize("  kbd  ", null, "usd", 100L, 500L, 99, 100, "price,asc");
        assertThat(boundary.query()).isEqualTo("kbd");
        assertThat(boundary.currency()).isEqualTo("USD");
        assertThat(boundary.sort()).isEqualTo(SearchSort.PRICE_ASC);
        assertThat(boundary.page()).isEqualTo(99);
        assertThat(boundary.size()).isEqualTo(100);
    }

    @Test
    void returns503AndRecordsLowCardinalityErrorMetricWhenElasticsearchUnavailable() throws Exception {
        when(elasticsearchClient.search(any(SearchRequest.class), eq(ProductDocument.class)))
                .thenThrow(new IOException("Connection refused"));

        assertThatThrownBy(() -> service.search("keyboard", null, "USD", null, null, 0, 20, "price_asc"))
                .isInstanceOf(SearchException.class)
                .satisfies(ex -> {
                    SearchException searchEx = (SearchException) ex;
                    assertThat(searchEx.getStatus()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
                    assertThat(searchEx.getErrorCode()).isEqualTo("SEARCH_UNAVAILABLE");
                });

        var counter = meterRegistry.find(SearchQueryMetrics.METRIC_QUERY_REQUESTS)
                .tag("sort", "price_asc")
                .tag("hasQuery", "true")
                .tag("outcome", "error")
                .counter();
        assertThat(counter).isNotNull();
        assertThat(counter.count()).isEqualTo(1.0);
    }
}
