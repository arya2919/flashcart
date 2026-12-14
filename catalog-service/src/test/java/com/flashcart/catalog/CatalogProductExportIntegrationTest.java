package com.flashcart.catalog;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.catalog.api.controller.InternalProductExportController;
import com.flashcart.catalog.domain.CategoryEntity;
import com.flashcart.catalog.domain.ProductEntity;
import com.flashcart.catalog.domain.ProductStatus;
import com.flashcart.catalog.repository.CategoryRepository;
import com.flashcart.catalog.repository.ProductRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.TestPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
@TestPropertySource(properties = {
        "flashcart.internal.token=test-internal-export-token"
})
class CatalogProductExportIntegrationTest {

    private static final String TOKEN = "test-internal-export-token";

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16.16-alpine");

    @Autowired
    private CategoryRepository categoryRepository;

    @Autowired
    private ProductRepository productRepository;

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    @BeforeEach
    void cleanDb() {
        productRepository.deleteAll();
        categoryRepository.deleteAll();
    }

    @Test
    void enforcesFailClosedInternalTokenAuthentication() {
        ResponseEntity<String> missingHeader = restTemplate.getForEntity("/internal/products/export", String.class);
        assertThat(missingHeader.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);

        HttpHeaders wrongHeaders = new HttpHeaders();
        wrongHeaders.set(InternalProductExportController.INTERNAL_TOKEN_HEADER, "wrong-token");
        ResponseEntity<String> wrongToken = restTemplate.exchange(
                "/internal/products/export", HttpMethod.GET, new HttpEntity<>(wrongHeaders), String.class
        );
        assertThat(wrongToken.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);

        ResponseEntity<String> countsUnauthorized = restTemplate.getForEntity("/internal/products/export/counts", String.class);
        assertThat(countsUnauthorized.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
    }

    @Test
    void exportsAllActiveAndInactiveProductsWithVersionsUsingKeysetPagination() throws Exception {
        UUID categoryId = UUID.randomUUID();
        categoryRepository.saveAndFlush(new CategoryEntity(categoryId, "Export Category", null));
        Instant now = Instant.now();

        List<UUID> ids = List.of(
                UUID.fromString("00000000-0000-4000-8000-000000000010"),
                UUID.fromString("00000000-0000-4000-8000-000000000020"),
                UUID.fromString("00000000-0000-4000-8000-000000000030"),
                UUID.fromString("00000000-0000-4000-8000-000000000040"),
                UUID.fromString("00000000-0000-4000-8000-000000000050")
        );
        for (int i = 0; i < ids.size(); i++) {
            ProductEntity entity = new ProductEntity(
                    ids.get(i), "EXP-" + i, "Export Product " + i, "Desc " + i,
                    1000L + i * 500L, "USD", categoryId, ProductStatus.ACTIVE, now
            );
            ProductEntity saved = productRepository.saveAndFlush(entity);
            if (i == 2) {
                // Update then deactivate -> version increments to 2 and status = INACTIVE
                saved.updateDetails("EXP-" + i, "Export Product Updated " + i, "Desc " + i,
                        2500L, "USD", categoryId, now.plusSeconds(1));
                saved = productRepository.saveAndFlush(saved);
                saved.deactivate(now.plusSeconds(2));
                productRepository.saveAndFlush(saved);
            }
        }

        HttpHeaders headers = new HttpHeaders();
        headers.set(InternalProductExportController.INTERNAL_TOKEN_HEADER, TOKEN);

        // Verify counts endpoint
        ResponseEntity<String> countsResp = restTemplate.exchange(
                "/internal/products/export/counts", HttpMethod.GET, new HttpEntity<>(headers), String.class
        );
        assertThat(countsResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        JsonNode countsJson = objectMapper.readTree(countsResp.getBody());
        assertThat(countsJson.path("total").asLong()).isEqualTo(5L);
        assertThat(countsJson.path("active").asLong()).isEqualTo(4L);
        assertThat(countsJson.path("inactive").asLong()).isEqualTo(1L);

        // Keyset paginate with limit=2 across all 5 rows
        List<JsonNode> exported = new ArrayList<>();
        String afterId = null;
        int pages = 0;
        while (true) {
            String url = afterId == null
                    ? "/internal/products/export?limit=2"
                    : "/internal/products/export?afterId=" + afterId + "&limit=2";
            ResponseEntity<String> batchResp = restTemplate.exchange(
                    url, HttpMethod.GET, new HttpEntity<>(headers), String.class
            );
            assertThat(batchResp.getStatusCode()).isEqualTo(HttpStatus.OK);
            JsonNode batchJson = objectMapper.readTree(batchResp.getBody());
            for (JsonNode item : batchJson.path("items")) {
                exported.add(item);
            }
            pages++;
            if (!batchJson.path("hasMore").asBoolean()) {
                break;
            }
            afterId = batchJson.path("nextAfterId").asText();
        }

        assertThat(pages).isEqualTo(3);
        assertThat(exported).hasSize(5);
        // Strictly ordered by UUID ascending
        assertThat(exported.stream().map(n -> UUID.fromString(n.path("id").asText())).toList())
                .containsExactlyElementsOf(ids);
        // Verify deactivated item includes INACTIVE status and version = 2
        JsonNode inactiveItem = exported.get(2);
        assertThat(inactiveItem.path("status").asText()).isEqualTo("INACTIVE");
        assertThat(inactiveItem.path("version").asLong()).isEqualTo(2L);
    }
}
