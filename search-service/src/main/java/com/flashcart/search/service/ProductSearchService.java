package com.flashcart.search.service;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.ElasticsearchException;
import co.elastic.clients.elasticsearch._types.SortOptions;
import co.elastic.clients.elasticsearch._types.SortOrder;
import co.elastic.clients.elasticsearch._types.query_dsl.BoolQuery;
import co.elastic.clients.elasticsearch._types.query_dsl.Query;
import co.elastic.clients.elasticsearch._types.query_dsl.TextQueryType;
import co.elastic.clients.elasticsearch.core.SearchRequest;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import co.elastic.clients.elasticsearch.core.search.Highlight;
import co.elastic.clients.elasticsearch.core.search.HighlighterEncoder;
import co.elastic.clients.elasticsearch.core.search.Hit;
import co.elastic.clients.json.JsonData;
import com.flashcart.search.api.dto.PagedResponse;
import com.flashcart.search.api.dto.SearchProductItem;
import com.flashcart.search.api.dto.SearchQueryParams;
import com.flashcart.search.api.dto.SearchSort;
import com.flashcart.search.api.error.SearchException;
import com.flashcart.search.config.SearchProperties;
import com.flashcart.search.index.ProductDocument;
import com.flashcart.search.metrics.SearchQueryMetrics;
import org.elasticsearch.client.ResponseException;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;

@Service
public class ProductSearchService {

    private static final String STATUS_ACTIVE = "ACTIVE";
    private static final Pattern CURRENCY_PATTERN = Pattern.compile("^[A-Z]{3}$");

    private final ElasticsearchClient elasticsearchClient;
    private final SearchProperties properties;
    private final SearchQueryMetrics metrics;

    public ProductSearchService(
            ElasticsearchClient elasticsearchClient,
            SearchProperties properties,
            SearchQueryMetrics metrics
    ) {
        this.elasticsearchClient = elasticsearchClient;
        this.properties = properties;
        this.metrics = metrics;
    }

    public PagedResponse<SearchProductItem> search(
            String rawQuery,
            UUID categoryId,
            String rawCurrency,
            Long minPriceCents,
            Long maxPriceCents,
            Integer rawPage,
            Integer rawSize,
            String rawSort
    ) {
        SearchQueryParams params = validateAndNormalize(
                rawQuery, categoryId, rawCurrency, minPriceCents, maxPriceCents, rawPage, rawSize, rawSort
        );

        long startNanos = System.nanoTime();
        try {
            SearchRequest request = buildSearchRequest(params);
            SearchResponse<ProductDocument> response = elasticsearchClient.search(request, ProductDocument.class);
            metrics.recordQuery(params.sort(), params.hasTextQuery(), "success", System.nanoTime() - startNanos);
            return mapResponse(response, params);
        } catch (ResponseException ex) {
            metrics.recordQuery(params.sort(), params.hasTextQuery(), "error", System.nanoTime() - startNanos);
            int status = ex.getResponse() != null && ex.getResponse().getStatusLine() != null
                    ? ex.getResponse().getStatusLine().getStatusCode()
                    : 503;
            throw mapElasticsearchError(status, ex);
        } catch (ElasticsearchException ex) {
            metrics.recordQuery(params.sort(), params.hasTextQuery(), "error", System.nanoTime() - startNanos);
            throw mapElasticsearchError(ex.status(), ex);
        } catch (IOException ex) {
            metrics.recordQuery(params.sort(), params.hasTextQuery(), "error", System.nanoTime() - startNanos);
            throw new SearchException(
                    HttpStatus.SERVICE_UNAVAILABLE,
                    "SEARCH_UNAVAILABLE",
                    "Search backend is currently unavailable",
                    ex
            );
        }
    }

    SearchQueryParams validateAndNormalize(
            String rawQuery,
            UUID categoryId,
            String rawCurrency,
            Long minPriceCents,
            Long maxPriceCents,
            Integer rawPage,
            Integer rawSize,
            String rawSort
    ) {
        String normalizedQuery = (rawQuery == null || rawQuery.isBlank()) ? null : rawQuery.trim();
        String normalizedCurrency = normalizeCurrency(rawCurrency);

        if (minPriceCents != null && minPriceCents < 0L) {
            throw invalidParam("minPrice must be >= 0");
        }
        if (maxPriceCents != null && maxPriceCents < 0L) {
            throw invalidParam("maxPrice must be >= 0");
        }
        if (minPriceCents != null && maxPriceCents != null && minPriceCents > maxPriceCents) {
            throw invalidParam("minPrice must be <= maxPrice");
        }
        if ((minPriceCents != null || maxPriceCents != null) && normalizedCurrency == null) {
            throw invalidParam("currency is required when filtering by minPrice or maxPrice");
        }

        SearchSort sort = SearchSort.parse(rawSort);
        if (sort.isPriceSort() && normalizedCurrency == null) {
            throw invalidParam("currency is required when sorting by price");
        }

        int page = rawPage != null ? rawPage : 0;
        int size = rawSize != null ? rawSize : properties.query().defaultPageSize();
        int maxPageSize = properties.query().maxPageSize();
        int maxResultWindow = properties.query().maxResultWindow();

        if (page < 0) {
            throw invalidParam("page must be >= 0");
        }
        if (size < 1 || size > maxPageSize) {
            throw invalidParam("size must be between 1 and " + maxPageSize);
        }

        long windowEnd = ((long) page + 1L) * size;
        if (windowEnd > maxResultWindow) {
            throw invalidParam(
                    "Pagination depth (page + 1) * size = " + windowEnd
                            + " exceeds maximum allowed window of " + maxResultWindow
            );
        }

        return new SearchQueryParams(
                normalizedQuery,
                categoryId,
                normalizedCurrency,
                minPriceCents,
                maxPriceCents,
                page,
                size,
                sort
        );
    }

    SearchRequest buildSearchRequest(SearchQueryParams params) {
        SearchRequest.Builder builder = new SearchRequest.Builder()
                .index(properties.index().alias())
                .from(params.page() * params.size())
                .size(params.size())
                .trackTotalHits(t -> t.enabled(true))
                .query(buildBoolQuery(params))
                .sort(buildSortOptions(params));

        if (params.hasTextQuery()) {
            builder.highlight(buildHighlight());
        }

        return builder.build();
    }

    private Query buildBoolQuery(SearchQueryParams params) {
        BoolQuery.Builder bool = new BoolQuery.Builder();

        if (params.hasTextQuery()) {
            String boostedNameField = formatBoostedNameField(properties.query().nameBoost());
            bool.must(m -> m.multiMatch(mm -> mm
                    .query(params.query())
                    .fields(boostedNameField, "description")
                    .type(TextQueryType.BestFields)
                    .fuzziness("AUTO")
                    .prefixLength(1)));
        } else {
            bool.must(m -> m.matchAll(ma -> ma));
        }

        // Mandatory ACTIVE status filter (non-scoring, cached bitset)
        bool.filter(f -> f.term(t -> t.field("status").value(STATUS_ACTIVE)));

        if (params.categoryId() != null) {
            bool.filter(f -> f.term(t -> t.field("categoryId").value(params.categoryId().toString())));
        }
        if (params.currency() != null) {
            bool.filter(f -> f.term(t -> t.field("currency").value(params.currency())));
        }
        if (params.minPriceCents() != null || params.maxPriceCents() != null) {
            bool.filter(f -> f.range(r -> r.untyped(u -> {
                u.field("priceCents");
                if (params.minPriceCents() != null) {
                    u.gte(JsonData.of(params.minPriceCents()));
                }
                if (params.maxPriceCents() != null) {
                    u.lte(JsonData.of(params.maxPriceCents()));
                }
                return u;
            })));
        }

        return bool.build()._toQuery();
    }

    private List<SortOptions> buildSortOptions(SearchQueryParams params) {
        List<SortOptions> sorts = new ArrayList<>(2);
        switch (params.sort()) {
            case RELEVANCE -> {
                if (params.hasTextQuery()) {
                    sorts.add(SortOptions.of(s -> s.score(sc -> sc.order(SortOrder.Desc))));
                } else {
                    sorts.add(SortOptions.of(s -> s.field(f -> f.field("createdAt").order(SortOrder.Desc))));
                }
            }
            case PRICE_ASC -> sorts.add(SortOptions.of(s -> s.field(f -> f.field("priceCents").order(SortOrder.Asc))));
            case PRICE_DESC -> sorts.add(SortOptions.of(s -> s.field(f -> f.field("priceCents").order(SortOrder.Desc))));
        }
        // Deterministic tie-breaker for stable pagination across equal scores or prices
        sorts.add(SortOptions.of(s -> s.field(f -> f.field("id").order(SortOrder.Asc))));
        return sorts;
    }

    private Highlight buildHighlight() {
        int fragmentSize = properties.query().highlightFragmentSize();
        int maxFragments = properties.query().highlightMaxFragments();
        return Highlight.of(h -> h
                .encoder(HighlighterEncoder.Html)
                .preTags("<em>")
                .postTags("</em>")
                .fields("name", f -> f.fragmentSize(fragmentSize).numberOfFragments(maxFragments))
                .fields("description", f -> f.fragmentSize(fragmentSize).numberOfFragments(maxFragments)));
    }

    private PagedResponse<SearchProductItem> mapResponse(
            SearchResponse<ProductDocument> response,
            SearchQueryParams params
    ) {
        long totalElements = response.hits().total() != null ? response.hits().total().value() : 0L;
        int totalPages = totalElements == 0L
                ? 0
                : (int) ((totalElements + params.size() - 1L) / params.size());

        List<SearchProductItem> items = new ArrayList<>(response.hits().hits().size());
        for (Hit<ProductDocument> hit : response.hits().hits()) {
            ProductDocument source = hit.source();
            if (source == null) {
                continue;
            }
            Map<String, List<String>> highlights = hit.highlight() != null ? hit.highlight() : Map.of();
            items.add(SearchProductItem.fromDocument(source, hit.score(), highlights));
        }

        boolean hasNext = (params.page() + 1) < totalPages;
        boolean hasPrevious = params.page() > 0;

        return new PagedResponse<>(
                items,
                params.page(),
                params.size(),
                totalElements,
                totalPages,
                hasNext,
                hasPrevious
        );
    }

    private String normalizeCurrency(String rawCurrency) {
        if (rawCurrency == null || rawCurrency.isBlank()) {
            return null;
        }
        String normalized = rawCurrency.trim().toUpperCase(Locale.ROOT);
        if (!CURRENCY_PATTERN.matcher(normalized).matches()) {
            throw invalidParam("currency must be a 3-letter ISO-4217 code (e.g. USD)");
        }
        return normalized;
    }

    private String formatBoostedNameField(float boost) {
        if (boost == (long) boost) {
            return "name^" + (long) boost;
        }
        return "name^" + boost;
    }

    private SearchException mapElasticsearchError(int status, Throwable cause) {
        if (status == 400) {
            return new SearchException(
                    HttpStatus.BAD_REQUEST,
                    "INVALID_PARAMETER",
                    "Invalid search query parameters",
                    cause
            );
        }
        return new SearchException(
                HttpStatus.SERVICE_UNAVAILABLE,
                "SEARCH_UNAVAILABLE",
                "Search backend is currently unavailable",
                cause
        );
    }

    private SearchException invalidParam(String message) {
        return new SearchException(HttpStatus.BAD_REQUEST, "INVALID_PARAMETER", message);
    }
}
