package com.flashcart.catalog;

import com.fasterxml.jackson.databind.JsonNode;
import com.flashcart.catalog.api.dto.CategoryResponse;
import com.flashcart.catalog.api.dto.CreateCategoryRequest;
import com.flashcart.catalog.api.dto.CreateProductRequest;
import com.flashcart.catalog.api.dto.PagedResponse;
import com.flashcart.catalog.api.dto.ProductResponse;
import com.flashcart.catalog.api.dto.UpdateProductRequest;
import com.flashcart.catalog.domain.ProductStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.net.URI;
import java.sql.Timestamp;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
class CatalogApiIntegrationTest {

    @Container
    @ServiceConnection
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16.16-alpine");

    private final TestRestTemplate restTemplate;
    private final JdbcTemplate jdbcTemplate;

    @Autowired
    CatalogApiIntegrationTest(TestRestTemplate restTemplate, JdbcTemplate jdbcTemplate) {
        this.restTemplate = restTemplate;
        this.jdbcTemplate = jdbcTemplate;
    }

    @BeforeEach
    void cleanDatabase() {
        jdbcTemplate.execute("TRUNCATE TABLE outbox_event, product, category, idempotency_key RESTART IDENTITY CASCADE");
    }

    @Test
    void categoryCrudValidationDuplicatesReplayConflictAndRollback() {
        // 1. Create root category
        ResponseEntity<CategoryResponse> rootResp = postJson(
                "/categories",
                "cat-root-1",
                new CreateCategoryRequest("  Electronics  ", null),
                CategoryResponse.class
        );
        assertThat(rootResp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(rootResp.getBody()).isNotNull();
        UUID rootId = rootResp.getBody().id();
        assertThat(rootResp.getHeaders().getLocation()).isEqualTo(URI.create("/categories/" + rootId));
        assertThat(rootResp.getBody().name()).isEqualTo("Electronics");
        assertThat(rootResp.getBody().parentId()).isNull();

        // 2. Replay same key & payload returns exact 201, Location, and body without duplicating row
        ResponseEntity<CategoryResponse> replayResp = postJson(
                "/categories",
                "cat-root-1",
                new CreateCategoryRequest("Electronics", null),
                CategoryResponse.class
        );
        assertThat(replayResp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(replayResp.getHeaders().getLocation()).isEqualTo(URI.create("/categories/" + rootId));
        assertThat(replayResp.getBody()).isEqualTo(rootResp.getBody());
        assertThat(countRows("category")).isEqualTo(1);
        assertThat(countIdempotencyRows("cat-root-1", "CREATE_CATEGORY")).isEqualTo(1);

        // 3. Same key with different payload -> 409 IDEMPOTENCY_CONFLICT
        ResponseEntity<JsonNode> conflictResp = postJson(
                "/categories",
                "cat-root-1",
                new CreateCategoryRequest("Books", null),
                JsonNode.class
        );
        assertThat(conflictResp.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(conflictResp.getBody().get("errorCode").asText()).isEqualTo("IDEMPOTENCY_CONFLICT");

        // 4. Duplicate root name with new key -> 409 DUPLICATE_CATEGORY + idempotency key rolled back
        ResponseEntity<JsonNode> dupRootResp = postJson(
                "/categories",
                "cat-root-dup",
                new CreateCategoryRequest("Electronics", null),
                JsonNode.class
        );
        assertThat(dupRootResp.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(dupRootResp.getBody().get("errorCode").asText()).isEqualTo("DUPLICATE_CATEGORY");
        assertThat(countIdempotencyRows("cat-root-dup", "CREATE_CATEGORY")).isZero();

        // 5. Missing parent -> 404 CATEGORY_NOT_FOUND + idempotency key rolled back
        ResponseEntity<JsonNode> missingParentResp = postJson(
                "/categories",
                "cat-missing-parent",
                new CreateCategoryRequest("Audio", UUID.randomUUID()),
                JsonNode.class
        );
        assertThat(missingParentResp.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(missingParentResp.getBody().get("errorCode").asText()).isEqualTo("CATEGORY_NOT_FOUND");
        assertThat(countIdempotencyRows("cat-missing-parent", "CREATE_CATEGORY")).isZero();

        // 6. Retry rolled-back key with valid parent succeeds
        ResponseEntity<CategoryResponse> childResp = postJson(
                "/categories",
                "cat-missing-parent",
                new CreateCategoryRequest("Audio", rootId),
                CategoryResponse.class
        );
        assertThat(childResp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(childResp.getBody()).isNotNull();
        assertThat(childResp.getBody().parentId()).isEqualTo(rootId);

        // 7. Duplicate sibling name -> 409 DUPLICATE_CATEGORY
        ResponseEntity<JsonNode> dupSiblingResp = postJson(
                "/categories",
                "cat-sib-dup",
                new CreateCategoryRequest("Audio", rootId),
                JsonNode.class
        );
        assertThat(dupSiblingResp.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(dupSiblingResp.getBody().get("errorCode").asText()).isEqualTo("DUPLICATE_CATEGORY");

        // 8. Missing Idempotency-Key & validation error -> 400
        ResponseEntity<JsonNode> missingHeaderResp = restTemplate.postForEntity(
                "/categories",
                new CreateCategoryRequest("Books", null),
                JsonNode.class
        );
        assertThat(missingHeaderResp.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(missingHeaderResp.getBody().get("errorCode").asText()).isEqualTo("MISSING_IDEMPOTENCY_KEY");

        ResponseEntity<JsonNode> blankNameResp = postJson(
                "/categories",
                "cat-blank",
                new CreateCategoryRequest("   ", null),
                JsonNode.class
        );
        assertThat(blankNameResp.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(blankNameResp.getBody().get("errorCode").asText()).isEqualTo("VALIDATION_ERROR");

        // 9. GET /categories returns flat JSON array ordered by name ASC, id ASC
        ResponseEntity<List<CategoryResponse>> listResp = restTemplate.exchange(
                "/categories",
                HttpMethod.GET,
                null,
                new ParameterizedTypeReference<>() {}
        );
        assertThat(listResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(listResp.getBody()).extracting(CategoryResponse::name).containsExactly("Audio", "Electronics");
        assertThat(countRows("category")).isEqualTo(2);
    }

    @Test
    void productCreateGetValidationDuplicatesReplayAndRollback() {
        UUID categoryId = createCategory("cat-p1", "Peripherals", null);

        // 1. Create product
        CreateProductRequest createReq = new CreateProductRequest(
                "  kbd-100  ", "  Mechanical Keyboard  ", "Hot-swappable", 12999L, "usd", categoryId
        );
        ResponseEntity<ProductResponse> createResp = postJson("/products", "prod-create-1", createReq, ProductResponse.class);
        assertThat(createResp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        ProductResponse created = createResp.getBody();
        assertThat(created).isNotNull();
        assertThat(createResp.getHeaders().getLocation()).isEqualTo(URI.create("/products/" + created.id()));
        assertThat(created.sku()).isEqualTo("KBD-100");
        assertThat(created.name()).isEqualTo("Mechanical Keyboard");
        assertThat(created.currency()).isEqualTo("USD");
        assertThat(created.status()).isEqualTo(ProductStatus.ACTIVE);
        assertThat(created.version()).isZero();

        // 2. GET /products/{id}
        ResponseEntity<ProductResponse> getResp = restTemplate.getForEntity("/products/" + created.id(), ProductResponse.class);
        assertThat(getResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(getResp.getBody()).isEqualTo(created);

        // 3. Replay POST /products with same key & equivalent payload
        ResponseEntity<ProductResponse> replayResp = postJson("/products", "prod-create-1", createReq, ProductResponse.class);
        assertThat(replayResp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(replayResp.getHeaders().getLocation()).isEqualTo(URI.create("/products/" + created.id()));
        assertThat(replayResp.getBody()).isEqualTo(created);
        assertThat(countRows("product")).isEqualTo(1);

        // 4. Same key with different payload -> 409 IDEMPOTENCY_CONFLICT
        ResponseEntity<JsonNode> conflictResp = postJson(
                "/products",
                "prod-create-1",
                new CreateProductRequest("KBD-999", "Other", "", 100L, "USD", categoryId),
                JsonNode.class
        );
        assertThat(conflictResp.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(conflictResp.getBody().get("errorCode").asText()).isEqualTo("IDEMPOTENCY_CONFLICT");

        // 5. Duplicate SKU with different key -> 409 DUPLICATE_SKU + rollback of idempotency key
        ResponseEntity<JsonNode> dupSkuResp = postJson(
                "/products",
                "prod-dup-sku",
                new CreateProductRequest("KBD-100", "Duplicate", "", 500L, "USD", categoryId),
                JsonNode.class
        );
        assertThat(dupSkuResp.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(dupSkuResp.getBody().get("errorCode").asText()).isEqualTo("DUPLICATE_SKU");
        assertThat(countIdempotencyRows("prod-dup-sku", "CREATE_PRODUCT")).isZero();

        // 6. Missing category -> 404 CATEGORY_NOT_FOUND + rollback
        ResponseEntity<JsonNode> missingCatResp = postJson(
                "/products",
                "prod-missing-cat",
                new CreateProductRequest("KBD-200", "No Cat", "", 500L, "USD", UUID.randomUUID()),
                JsonNode.class
        );
        assertThat(missingCatResp.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(missingCatResp.getBody().get("errorCode").asText()).isEqualTo("CATEGORY_NOT_FOUND");
        assertThat(countIdempotencyRows("prod-missing-cat", "CREATE_PRODUCT")).isZero();

        // 7. Invalid currency & invalid UUID on GET -> 400
        ResponseEntity<JsonNode> badCurrencyResp = postJson(
                "/products",
                "prod-bad-cur",
                new CreateProductRequest("KBD-300", "Bad Cur", "", 500L, "JPY", categoryId),
                JsonNode.class
        );
        assertThat(badCurrencyResp.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(badCurrencyResp.getBody().get("errorCode").asText()).isEqualTo("UNSUPPORTED_CURRENCY");

        ResponseEntity<JsonNode> badUuidResp = restTemplate.getForEntity("/products/not-a-uuid", JsonNode.class);
        assertThat(badUuidResp.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(badUuidResp.getBody().get("errorCode").asText()).isEqualTo("INVALID_PARAMETER");

        ResponseEntity<JsonNode> missingProdResp = restTemplate.getForEntity("/products/" + UUID.randomUUID(), JsonNode.class);
        assertThat(missingProdResp.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(missingProdResp.getBody().get("errorCode").asText()).isEqualTo("PRODUCT_NOT_FOUND");
    }

    @Test
    void productUpdateOptimisticLockingReplayAndResourceIdConflict() {
        UUID categoryId = createCategory("cat-u1", "Accessories", null);
        ProductResponse product1 = createProduct("prod-u1", "MOUSE-01", "Mouse", 2500L, categoryId);
        ProductResponse product2 = createProduct("prod-u2", "MOUSE-02", "Mouse Pro", 4500L, categoryId);

        // 1. Update product1 with version 0 -> 200 OK, version incremented to 1
        UpdateProductRequest updateReq = new UpdateProductRequest(
                "MOUSE-01", "Wireless Mouse", "2.4GHz", 2999L, "USD", categoryId, 0L
        );
        ResponseEntity<ProductResponse> updateResp = putJson(
                "/products/" + product1.id(), "upd-key-1", updateReq, ProductResponse.class
        );
        assertThat(updateResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(updateResp.getBody()).isNotNull();
        assertThat(updateResp.getBody().version()).isEqualTo(1L);
        assertThat(updateResp.getBody().priceCents()).isEqualTo(2999L);
        assertThat(queryProductVersion(product1.id())).isEqualTo(1L);

        // 2. Replay same PUT key with original version 0 -> replays 200 OK with version 1 (no stale-version error)
        ResponseEntity<ProductResponse> replayResp = putJson(
                "/products/" + product1.id(), "upd-key-1", updateReq, ProductResponse.class
        );
        assertThat(replayResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(replayResp.getBody()).isEqualTo(updateResp.getBody());
        assertThat(queryProductVersion(product1.id())).isEqualTo(1L);

        // 3. Reuse same PUT key on different resource ID (product2) -> 409 IDEMPOTENCY_CONFLICT
        ResponseEntity<JsonNode> resourceConflictResp = putJson(
                "/products/" + product2.id(), "upd-key-1", updateReq, JsonNode.class
        );
        assertThat(resourceConflictResp.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(resourceConflictResp.getBody().get("errorCode").asText()).isEqualTo("IDEMPOTENCY_CONFLICT");

        // 4. Stale version 0 with a NEW key -> 409 OPTIMISTIC_LOCK_CONFLICT + rollback
        ResponseEntity<JsonNode> staleResp = putJson(
                "/products/" + product1.id(),
                "upd-key-stale",
                new UpdateProductRequest("MOUSE-01", "Stale", "", 1000L, "USD", categoryId, 0L),
                JsonNode.class
        );
        assertThat(staleResp.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(staleResp.getBody().get("errorCode").asText()).isEqualTo("OPTIMISTIC_LOCK_CONFLICT");
        assertThat(queryProductVersion(product1.id())).isEqualTo(1L);
        assertThat(countIdempotencyRows("upd-key-stale", "UPDATE_PRODUCT")).isZero();

        // 5. Duplicate SKU on PUT -> 409 DUPLICATE_SKU + rollback
        ResponseEntity<JsonNode> dupSkuPut = putJson(
                "/products/" + product1.id(),
                "upd-key-dup-sku",
                new UpdateProductRequest("MOUSE-02", "Collision", "", 2999L, "USD", categoryId, 1L),
                JsonNode.class
        );
        assertThat(dupSkuPut.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(dupSkuPut.getBody().get("errorCode").asText()).isEqualTo("DUPLICATE_SKU");
        assertThat(countIdempotencyRows("upd-key-dup-sku", "UPDATE_PRODUCT")).isZero();
    }

    @Test
    void softDeleteReplayBodyless204InactiveVisibilityAndResourceIdConflict() {
        UUID categoryId = createCategory("cat-d1", "Displays", null);
        ProductResponse product1 = createProduct("prod-d1", "MON-01", "Monitor 27", 35000L, categoryId);
        ProductResponse product2 = createProduct("prod-d2", "MON-02", "Monitor 32", 55000L, categoryId);

        // 1. Soft delete product1 -> bodyless 204 No Content
        ResponseEntity<String> delResp = deleteWithKey("/products/" + product1.id(), "del-key-1", String.class);
        assertThat(delResp.getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);
        assertThat(delResp.getBody()).isNull();

        String statusAfterDelete = jdbcTemplate.queryForObject(
                "SELECT status FROM product WHERE id = ?", String.class, product1.id()
        );
        long versionAfterDelete = queryProductVersion(product1.id());
        Timestamp updatedAtAfterDelete = jdbcTemplate.queryForObject(
                "SELECT updated_at FROM product WHERE id = ?", Timestamp.class, product1.id()
        );
        assertThat(statusAfterDelete).isEqualTo("INACTIVE");
        assertThat(versionAfterDelete).isEqualTo(1L);

        // Verify stored idempotency row has status COMPLETED, response_status 204, NULL response_body
        Integer storedStatus = jdbcTemplate.queryForObject(
                "SELECT response_status FROM idempotency_key WHERE key = ? AND operation = 'DELETE_PRODUCT' AND status = 'COMPLETED' AND response_body IS NULL",
                Integer.class,
                "del-key-1"
        );
        assertThat(storedStatus).isEqualTo(204);

        // 2. Replay DELETE with same key -> bodyless 204, version & updated_at unchanged
        ResponseEntity<String> replayDel = deleteWithKey("/products/" + product1.id(), "del-key-1", String.class);
        assertThat(replayDel.getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);
        assertThat(replayDel.getBody()).isNull();
        assertThat(queryProductVersion(product1.id())).isEqualTo(versionAfterDelete);

        // 3. Repeated DELETE on already-INACTIVE product with a NEW key -> bodyless 204 without mutating version/updated_at
        ResponseEntity<String> secondDel = deleteWithKey("/products/" + product1.id(), "del-key-2", String.class);
        assertThat(secondDel.getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);
        assertThat(secondDel.getBody()).isNull();
        assertThat(queryProductVersion(product1.id())).isEqualTo(versionAfterDelete);
        Timestamp updatedAtAfterSecondDel = jdbcTemplate.queryForObject(
                "SELECT updated_at FROM product WHERE id = ?", Timestamp.class, product1.id()
        );
        assertThat(updatedAtAfterSecondDel).isEqualTo(updatedAtAfterDelete);

        // 4. Reuse DELETE key on a different product -> 409 IDEMPOTENCY_CONFLICT
        ResponseEntity<JsonNode> delConflict = deleteWithKey("/products/" + product2.id(), "del-key-1", JsonNode.class);
        assertThat(delConflict.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(delConflict.getBody().get("errorCode").asText()).isEqualTo("IDEMPOTENCY_CONFLICT");

        // 5. Inactive product hidden from GET /products/{id} and GET /products, rejected by PUT
        ResponseEntity<JsonNode> getInactive = restTemplate.getForEntity("/products/" + product1.id(), JsonNode.class);
        assertThat(getInactive.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(getInactive.getBody().get("errorCode").asText()).isEqualTo("PRODUCT_NOT_FOUND");

        ResponseEntity<JsonNode> putInactive = putJson(
                "/products/" + product1.id(),
                "upd-inactive",
                new UpdateProductRequest("MON-01", "Revive?", "", 35000L, "USD", categoryId, versionAfterDelete),
                JsonNode.class
        );
        assertThat(putInactive.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(putInactive.getBody().get("errorCode").asText()).isEqualTo("PRODUCT_INACTIVE");
        assertThat(countIdempotencyRows("upd-inactive", "UPDATE_PRODUCT")).isZero();

        ResponseEntity<PagedResponse<ProductResponse>> activeList = restTemplate.exchange(
                "/products",
                HttpMethod.GET,
                null,
                new ParameterizedTypeReference<>() {}
        );
        assertThat(activeList.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(activeList.getBody().items()).extracting(ProductResponse::id).containsExactly(product2.id());

        // 6. Delete non-existent product -> 404 PRODUCT_NOT_FOUND + rollback
        ResponseEntity<JsonNode> delMissing = deleteWithKey("/products/" + UUID.randomUUID(), "del-missing", JsonNode.class);
        assertThat(delMissing.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(delMissing.getBody().get("errorCode").asText()).isEqualTo("PRODUCT_NOT_FOUND");
        assertThat(countIdempotencyRows("del-missing", "DELETE_PRODUCT")).isZero();
    }

    @Test
    void listProductsPaginationCategoryFilterAndDeterministicSorting() {
        UUID catAudio = createCategory("cat-list-1", "Audio", null);
        UUID catVideo = createCategory("cat-list-2", "Video", null);

        ProductResponse p1 = createProduct("p-l1", "AUD-01", "Earbuds", 5000L, catAudio);
        ProductResponse p2 = createProduct("p-l2", "AUD-02", "Headset", 5000L, catAudio);
        ProductResponse p3 = createProduct("p-l3", "VID-01", "Webcam", 9000L, catVideo);
        ProductResponse inactive = createProduct("p-l4", "VID-02", "Old Cam", 1000L, catVideo);
        deleteWithKey("/products/" + inactive.id(), "del-l4", String.class);

        // 1. Sort by priceCents,asc with deterministic id ASC tie-breaker for equal prices (5000)
        ResponseEntity<PagedResponse<ProductResponse>> sortedAsc = restTemplate.exchange(
                "/products?page=0&size=2&sort=priceCents,asc",
                HttpMethod.GET,
                null,
                new ParameterizedTypeReference<>() {}
        );
        assertThat(sortedAsc.getStatusCode()).isEqualTo(HttpStatus.OK);
        PagedResponse<ProductResponse> page0 = sortedAsc.getBody();
        assertThat(page0).isNotNull();
        assertThat(page0.totalElements()).isEqualTo(3);
        assertThat(page0.totalPages()).isEqualTo(2);
        assertThat(page0.hasNext()).isTrue();
        assertThat(page0.hasPrevious()).isFalse();
        // PostgreSQL sorts UUIDs lexicographically (unsigned 128-bit), unlike Java's signed UUID.compareTo
        List<UUID> expectedTiedOrder = List.of(p1.id(), p2.id()).stream()
                .sorted(Comparator.comparing(UUID::toString))
                .toList();
        assertThat(page0.items()).extracting(ProductResponse::id).containsExactlyElementsOf(expectedTiedOrder);

        // 2. Second page returns the highest-priced product
        ResponseEntity<PagedResponse<ProductResponse>> page1Resp = restTemplate.exchange(
                "/products?page=1&size=2&sort=priceCents,asc",
                HttpMethod.GET,
                null,
                new ParameterizedTypeReference<>() {}
        );
        assertThat(page1Resp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(page1Resp.getBody().items()).extracting(ProductResponse::id).containsExactly(p3.id());
        assertThat(page1Resp.getBody().hasNext()).isFalse();
        assertThat(page1Resp.getBody().hasPrevious()).isTrue();

        // 3. Filter by categoryId excludes other categories and inactive products
        ResponseEntity<PagedResponse<ProductResponse>> videoOnly = restTemplate.exchange(
                "/products?categoryId=" + catVideo,
                HttpMethod.GET,
                null,
                new ParameterizedTypeReference<>() {}
        );
        assertThat(videoOnly.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(videoOnly.getBody().totalElements()).isEqualTo(1);
        assertThat(videoOnly.getBody().items()).extracting(ProductResponse::id).containsExactly(p3.id());

        // 4. Invalid pagination and non-allowlisted sort -> 400 INVALID_PARAMETER
        assertThat(restTemplate.getForEntity("/products?page=-1", JsonNode.class).getStatusCode())
                .isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(restTemplate.getForEntity("/products?size=101", JsonNode.class).getStatusCode())
                .isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(restTemplate.getForEntity("/products?sort=secretField,asc", JsonNode.class).getStatusCode())
                .isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(restTemplate.getForEntity("/products?categoryId=bad-uuid", JsonNode.class).getStatusCode())
                .isEqualTo(HttpStatus.BAD_REQUEST);
    }

    private UUID createCategory(String key, String name, UUID parentId) {
        ResponseEntity<CategoryResponse> resp = postJson(
                "/categories", key, new CreateCategoryRequest(name, parentId), CategoryResponse.class
        );
        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(resp.getBody()).isNotNull();
        return resp.getBody().id();
    }

    private ProductResponse createProduct(String key, String sku, String name, long priceCents, UUID categoryId) {
        ResponseEntity<ProductResponse> resp = postJson(
                "/products", key, new CreateProductRequest(sku, name, "", priceCents, "USD", categoryId), ProductResponse.class
        );
        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(resp.getBody()).isNotNull();
        return resp.getBody();
    }

    private <T> ResponseEntity<T> postJson(String path, String idempotencyKey, Object body, Class<T> responseType) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("Idempotency-Key", idempotencyKey);
        return restTemplate.exchange(path, HttpMethod.POST, new HttpEntity<>(body, headers), responseType);
    }

    private <T> ResponseEntity<T> putJson(String path, String idempotencyKey, Object body, Class<T> responseType) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("Idempotency-Key", idempotencyKey);
        return restTemplate.exchange(path, HttpMethod.PUT, new HttpEntity<>(body, headers), responseType);
    }

    private <T> ResponseEntity<T> deleteWithKey(String path, String idempotencyKey, Class<T> responseType) {
        HttpHeaders headers = new HttpHeaders();
        headers.set("Idempotency-Key", idempotencyKey);
        return restTemplate.exchange(path, HttpMethod.DELETE, new HttpEntity<>(headers), responseType);
    }

    private int countRows(String table) {
        Integer count = jdbcTemplate.queryForObject("SELECT count(*) FROM " + table, Integer.class);
        return count != null ? count : 0;
    }

    private int countIdempotencyRows(String key, String operation) {
        Integer count = jdbcTemplate.queryForObject(
                "SELECT count(*) FROM idempotency_key WHERE key = ? AND operation = ?",
                Integer.class,
                key,
                operation
        );
        return count != null ? count : 0;
    }

    private long queryProductVersion(UUID productId) {
        Long version = jdbcTemplate.queryForObject(
                "SELECT version FROM product WHERE id = ?",
                Long.class,
                productId
        );
        return version != null ? version : -1L;
    }
}
