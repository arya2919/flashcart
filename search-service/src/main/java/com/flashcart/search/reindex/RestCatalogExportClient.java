package com.flashcart.search.reindex;

import com.flashcart.search.config.SearchProperties;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.time.Duration;
import java.util.UUID;

@Component
public class RestCatalogExportClient implements CatalogExportClient {

    private static final String INTERNAL_TOKEN_HEADER = "X-Internal-Token";

    private final RestClient restClient;
    private final SearchProperties properties;

    public RestCatalogExportClient(RestClient.Builder restClientBuilder, SearchProperties properties) {
        this.properties = properties;
        SimpleClientHttpRequestFactory requestFactory = new SimpleClientHttpRequestFactory();
        requestFactory.setConnectTimeout(Duration.ofMillis(properties.catalog().connectTimeoutMs()));
        requestFactory.setReadTimeout(Duration.ofMillis(properties.catalog().readTimeoutMs()));
        this.restClient = restClientBuilder
                .baseUrl(properties.catalog().baseUrl())
                .requestFactory(requestFactory)
                .build();
    }

    @Override
    public CatalogExportBatch exportBatch(UUID afterId, int limit) {
        String token = requireInternalToken();
        return restClient.get()
                .uri(uriBuilder -> {
                    uriBuilder.path("/internal/products/export").queryParam("limit", limit);
                    if (afterId != null) {
                        uriBuilder.queryParam("afterId", afterId);
                    }
                    return uriBuilder.build();
                })
                .header(INTERNAL_TOKEN_HEADER, token)
                .retrieve()
                .body(CatalogExportBatch.class);
    }

    @Override
    public CatalogExportCounts fetchCounts() {
        String token = requireInternalToken();
        return restClient.get()
                .uri("/internal/products/export/counts")
                .header(INTERNAL_TOKEN_HEADER, token)
                .retrieve()
                .body(CatalogExportCounts.class);
    }

    private String requireInternalToken() {
        String token = properties.catalog().internalToken();
        if (token == null || token.isBlank()) {
            throw new IllegalStateException(
                    "CATALOG_INTERNAL_TOKEN (flashcart.search.catalog.internal-token) is not configured"
            );
        }
        return token;
    }
}
