package com.flashcart.search;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.Refresh;
import co.elastic.clients.elasticsearch._types.VersionType;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.search.index.ElasticsearchIndexBootstrapper;
import com.flashcart.search.index.ProductDocument;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureObservability
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class SearchApiIntegrationTest {

    private static final UUID CATEGORY_PERIPHERALS = UUID.fromString("11111111-1111-4111-8111-111111111111");
    private static final UUID CATEGORY_ACCESSORIES = UUID.fromString("22222222-2222-4222-8222-222222222222");

    private static final UUID ID_KBD_TITLE = UUID.fromString("00000000-0000-4000-8000-000000000001");
    private static final UUID ID_MAT_DESC = UUID.fromString("00000000-0000-4000-8000-000000000002");
    private static final UUID ID_TIE_LOW = UUID.fromString("00000000-0000-4000-8000-000000000003");
    private static final UUID ID_TIE_HIGH = UUID.fromString("00000000-0000-4000-8000-000000000004");
    private static final UUID ID_EUR_ITEM = UUID.fromString("00000000-0000-4000-8000-000000000005");
    private static final UUID ID_INACTIVE_KBD = UUID.fromString("00000000-0000-4000-8000-000000000006");
    private static final UUID ID_XSS_ITEM = UUID.fromString("00000000-0000-4000-8000-000000000007");

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", SearchTestContainers.KAFKA::getBootstrapServers);
        registry.add("spring.kafka.listener.auto-startup", () -> "false");
        registry.add("spring.kafka.admin.auto-create", () -> "false");
        registry.add("flashcart.search.elasticsearch.uris", () -> "http://" + SearchTestContainers.ELASTICSEARCH.getHttpHostAddress());
        registry.add("flashcart.search.bootstrap.enabled", () -> "true");
        registry.add("flashcart.search.kafka.recovery.enabled", () -> "false");
    }

    @Autowired
    private ElasticsearchClient elasticsearchClient;

    @Autowired
    private ElasticsearchIndexBootstrapper bootstrapper;

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    @BeforeAll
    void seedTestDocuments() throws Exception {
        bootstrapper.ensureIndexAndAliasReady();
        // Clear any residual documents from earlier test classes sharing the ES container
        elasticsearchClient.deleteByQuery(d -> d
                .index("products_v1")
                .query(q -> q.matchAll(ma -> ma))
                .refresh(true));

        Instant base = Instant.parse("2026-12-10T12:00:00Z");

        indexDoc(new ProductDocument(
                ID_KBD_TITLE, "API-KBD-01", "Mechanical Keyboard",
                "Compact wireless board with tactile switches",
                12999L, "USD", CATEGORY_PERIPHERALS, "ACTIVE", 0L, base.plusSeconds(10), base.plusSeconds(10)
        ));
        indexDoc(new ProductDocument(
                ID_MAT_DESC, "API-MAT-02", "Desk Mat XL",
                "Soft stitched pad designed for your mechanical keyboard and mouse",
                2999L, "USD", CATEGORY_ACCESSORIES, "ACTIVE", 0L, base.plusSeconds(20), base.plusSeconds(20)
        ));
        indexDoc(new ProductDocument(
                ID_TIE_LOW, "API-TIE-03", "USB-C Hub Alpha",
                "Seven port aluminum hub",
                4999L, "USD", CATEGORY_ACCESSORIES, "ACTIVE", 0L, base.plusSeconds(30), base.plusSeconds(30)
        ));
        indexDoc(new ProductDocument(
                ID_TIE_HIGH, "API-TIE-04", "USB-C Hub Beta",
                "Compact travel hub",
                4999L, "USD", CATEGORY_ACCESSORIES, "ACTIVE", 0L, base.plusSeconds(40), base.plusSeconds(40)
        ));
        indexDoc(new ProductDocument(
                ID_EUR_ITEM, "API-EUR-05", "Studio Keyboard EU",
                "European layout wireless keyboard",
                11999L, "EUR", CATEGORY_PERIPHERALS, "ACTIVE", 0L, base.plusSeconds(50), base.plusSeconds(50)
        ));
        indexDoc(new ProductDocument(
                ID_INACTIVE_KBD, "API-DEL-06", "Retired Mechanical Keyboard",
                "Discontinued keyboard model",
                9999L, "USD", CATEGORY_PERIPHERALS, "INACTIVE", 1L, base.plusSeconds(60), base.plusSeconds(60)
        ));
        indexDoc(new ProductDocument(
                ID_XSS_ITEM, "API-XSS-07", "Safe <script>alert(1)</script> Gadget",
                "Contains <b>raw</b> HTML & keyboard accessory text",
                5999L, "USD", CATEGORY_ACCESSORIES, "ACTIVE", 0L, base.plusSeconds(70), base.plusSeconds(70)
        ));

        elasticsearchClient.indices().refresh(r -> r.index("products"));
    }

    @Test
    void ranksNameBoostAboveDescriptionMatchSupportsTyposAndSafeHtmlHighlights() throws Exception {
        // 1. Name boost (name^3) outranks description-only match
        JsonNode body = getJson("/search?q=keyboard&currency=USD");
        assertThat(body.path("totalElements").asLong()).isEqualTo(3L);
        assertThat(body.path("items").get(0).path("id").asText()).isEqualTo(ID_KBD_TITLE.toString());
        assertThat(body.path("items").get(0).path("score").isNumber()).isTrue();
        assertThat(body.path("items").get(0).path("highlights").path("name").get(0).asText())
                .contains("<em>Keyboard</em>");

        // 2. Typo tolerance via fuzziness=AUTO ("keybord" -> "Keyboard")
        JsonNode fuzzy = getJson("/search?q=keybord&currency=USD");
        assertThat(fuzzy.path("totalElements").asLong()).isGreaterThanOrEqualTo(1L);
        assertThat(fuzzy.path("items").get(0).path("id").asText()).isEqualTo(ID_KBD_TITLE.toString());

        // 3. Safe HTML highlight encoding (escapes <script> while preserving <em>)
        JsonNode xss = getJson("/search?q=gadget&currency=USD");
        assertThat(xss.path("totalElements").asLong()).isEqualTo(1L);
        String highlightedName = xss.path("items").get(0).path("highlights").path("name").get(0).asText();
        assertThat(highlightedName).contains("&lt;script&gt;alert(1)&lt;&#x2F;script&gt;");
        assertThat(highlightedName).contains("<em>Gadget</em>");
        assertThat(highlightedName).doesNotContain("<script>");
    }

    @Test
    void excludesInactiveProductsAndSupportsEmptyMatchAllQuery() throws Exception {
        // Empty query (match_all) returns all 6 ACTIVE products, never the 1 INACTIVE product
        JsonNode all = getJson("/search");
        assertThat(all.path("totalElements").asLong()).isEqualTo(6L);
        assertThat(all.path("totalPages").asInt()).isEqualTo(1);
        assertThat(all.path("hasNext").asBoolean()).isFalse();
        assertThat(all.path("hasPrevious").asBoolean()).isFalse();
        List<String> returnedIds = extractIds(all);
        assertThat(returnedIds).doesNotContain(ID_INACTIVE_KBD.toString());
        // Empty query skips scoring (nullable score) and returns empty highlights
        assertThat(all.path("items").get(0).path("score").isNull()).isTrue();
        assertThat(all.path("items").get(0).path("highlights").isEmpty()).isTrue();

        // Direct text query for retired keyboard also excludes INACTIVE
        JsonNode retired = getJson("/search?q=Retired");
        assertThat(retired.path("totalElements").asLong()).isZero();
    }

    @Test
    void filtersByCategoryCurrencyAndIntegerMinorUnitPriceRange() throws Exception {
        // Category + currency filter
        JsonNode peripheralsEur = getJson("/search?category=" + CATEGORY_PERIPHERALS + "&currency=EUR");
        assertThat(peripheralsEur.path("totalElements").asLong()).isEqualTo(1L);
        assertThat(peripheralsEur.path("items").get(0).path("id").asText()).isEqualTo(ID_EUR_ITEM.toString());

        // Price range filter in integer minor units (USD 4000..6000 -> two 4999 hubs + one 5999 gadget)
        JsonNode range = getJson("/search?currency=USD&minPrice=4000&maxPrice=6000");
        assertThat(range.path("totalElements").asLong()).isEqualTo(3L);
        assertThat(extractIds(range)).containsExactlyInAnyOrder(
                ID_TIE_LOW.toString(), ID_TIE_HIGH.toString(), ID_XSS_ITEM.toString()
        );
    }

    @Test
    void sortsByPriceWithDeterministicIdTieBreakingAndNullableScores() throws Exception {
        JsonNode asc = getJson("/search?currency=USD&sort=price_asc");
        assertThat(asc.path("totalElements").asLong()).isEqualTo(5L);
        List<String> ascIds = extractIds(asc);
        // Prices: 2999 (MAT), 4999 (TIE_LOW < TIE_HIGH by id:asc), 5999 (XSS), 12999 (KBD)
        assertThat(ascIds).containsExactly(
                ID_MAT_DESC.toString(),
                ID_TIE_LOW.toString(),
                ID_TIE_HIGH.toString(),
                ID_XSS_ITEM.toString(),
                ID_KBD_TITLE.toString()
        );
        // Price sorting skips BM25 scoring -> score is null
        for (JsonNode item : asc.path("items")) {
            assertThat(item.path("score").isNull()).isTrue();
        }

        JsonNode desc = getJson("/search?currency=USD&sort=price_desc");
        List<String> descIds = extractIds(desc);
        // Prices desc: 12999, 5999, 4999 (TIE_LOW < TIE_HIGH by id:asc tie-breaker!), 2999
        assertThat(descIds).containsExactly(
                ID_KBD_TITLE.toString(),
                ID_XSS_ITEM.toString(),
                ID_TIE_LOW.toString(),
                ID_TIE_HIGH.toString(),
                ID_MAT_DESC.toString()
        );
    }

    @Test
    void paginatesDeterministicallyWithCatalogPaginationEnvelope() throws Exception {
        JsonNode page0 = getJson("/search?currency=USD&sort=price_asc&page=0&size=2");
        assertThat(page0.path("page").asInt()).isEqualTo(0);
        assertThat(page0.path("size").asInt()).isEqualTo(2);
        assertThat(page0.path("totalElements").asLong()).isEqualTo(5L);
        assertThat(page0.path("totalPages").asInt()).isEqualTo(3);
        assertThat(page0.path("hasNext").asBoolean()).isTrue();
        assertThat(page0.path("hasPrevious").asBoolean()).isFalse();
        assertThat(extractIds(page0)).containsExactly(ID_MAT_DESC.toString(), ID_TIE_LOW.toString());

        JsonNode page1 = getJson("/search?currency=USD&sort=price_asc&page=1&size=2");
        assertThat(page1.path("hasNext").asBoolean()).isTrue();
        assertThat(page1.path("hasPrevious").asBoolean()).isTrue();
        assertThat(extractIds(page1)).containsExactly(ID_TIE_HIGH.toString(), ID_XSS_ITEM.toString());

        JsonNode page2 = getJson("/search?currency=USD&sort=price_asc&page=2&size=2");
        assertThat(page2.path("hasNext").asBoolean()).isFalse();
        assertThat(page2.path("hasPrevious").asBoolean()).isTrue();
        assertThat(extractIds(page2)).containsExactly(ID_KBD_TITLE.toString());
    }

    @Test
    void returnsEmptyEnvelopeForNoMatchesAnd400ForInvalidParameters() throws Exception {
        JsonNode empty = getJson("/search?q=nonexistentproductxyz");
        assertThat(empty.path("items").isEmpty()).isTrue();
        assertThat(empty.path("totalElements").asLong()).isZero();
        assertThat(empty.path("totalPages").asInt()).isZero();
        assertThat(empty.path("hasNext").asBoolean()).isFalse();
        assertThat(empty.path("hasPrevious").asBoolean()).isFalse();

        // Validation errors -> 400 Bad Request ProblemDetail
        assertBadRequest("/search?minPrice=1000");
        assertBadRequest("/search?sort=price_asc");
        assertBadRequest("/search?currency=USD&minPrice=5000&maxPrice=1000");
        assertBadRequest("/search?size=101");
        assertBadRequest("/search?page=100&size=100");
        assertBadRequest("/search?category=not-a-uuid");
        assertBadRequest("/search?sort=unknown");
    }

    @Test
    void exposesLowCardinalityQueryMetricsAtPrometheusEndpoint() throws Exception {
        getJson("/search?q=keyboard&currency=USD");
        ResponseEntity<String> prom = restTemplate.getForEntity("/actuator/prometheus", String.class);
        assertThat(prom.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(prom.getBody()).contains("search_query_duration_seconds");
        assertThat(prom.getBody()).contains("search_query_requests_total");
    }

    private void indexDoc(ProductDocument doc) throws Exception {
        elasticsearchClient.index(r -> r
                .index("products_v1")
                .id(doc.id().toString())
                .version(doc.version() + 1L)
                .versionType(VersionType.External)
                .refresh(Refresh.False)
                .document(doc));
    }

    private JsonNode getJson(String uri) throws Exception {
        ResponseEntity<String> response = restTemplate.getForEntity(uri, String.class);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        return objectMapper.readTree(response.getBody());
    }

    private void assertBadRequest(String uri) throws Exception {
        ResponseEntity<String> response = restTemplate.getForEntity(uri, String.class);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        JsonNode error = objectMapper.readTree(response.getBody());
        assertThat(error.path("errorCode").asText()).isEqualTo("INVALID_PARAMETER");
    }

    private List<String> extractIds(JsonNode pagedJson) {
        List<String> ids = new java.util.ArrayList<>();
        for (JsonNode item : pagedJson.path("items")) {
            ids.add(item.path("id").asText());
        }
        return ids;
    }
}
