package com.flashcart.catalog;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.catalog.api.dto.CategoryResponse;
import com.flashcart.catalog.api.dto.CreateCategoryRequest;
import com.flashcart.catalog.api.dto.CreateProductRequest;
import com.flashcart.catalog.api.dto.ProductResponse;
import com.flashcart.catalog.api.dto.UpdateProductRequest;
import com.flashcart.catalog.domain.OutboxEventEntity;
import com.flashcart.catalog.domain.ProductEntity;
import com.flashcart.catalog.domain.ProductStatus;
import com.flashcart.catalog.outbox.OutboxService;
import com.flashcart.catalog.repository.IdempotencyKeyRepository;
import com.flashcart.catalog.repository.OutboxEventRepository;
import com.flashcart.common.event.EventEnvelope;
import com.flashcart.common.event.catalog.CatalogEventContract;
import com.flashcart.common.event.catalog.ProductEventPayload;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.IllegalTransactionStateException;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(OutboxRecordingIntegrationTest.OutboxFailureHooksConfig.class)
@Testcontainers
class OutboxRecordingIntegrationTest {

    @Container
    @ServiceConnection
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16.16-alpine");

    private final TestRestTemplate restTemplate;
    private final JdbcTemplate jdbcTemplate;
    private final OutboxEventRepository outboxEventRepository;
    private final OutboxService outboxService;
    private final ObjectMapper objectMapper;
    private final FailureHooks hooks;

    @Autowired
    OutboxRecordingIntegrationTest(
            TestRestTemplate restTemplate,
            JdbcTemplate jdbcTemplate,
            OutboxEventRepository outboxEventRepository,
            OutboxService outboxService,
            ObjectMapper objectMapper,
            FailureHooks hooks
    ) {
        this.restTemplate = restTemplate;
        this.jdbcTemplate = jdbcTemplate;
        this.outboxEventRepository = outboxEventRepository;
        this.outboxService = outboxService;
        this.objectMapper = objectMapper;
        this.hooks = hooks;
    }

    @BeforeEach
    void cleanDatabase() {
        hooks.reset();
        jdbcTemplate.execute("TRUNCATE TABLE outbox_event, product, category, idempotency_key RESTART IDENTITY CASCADE");
    }

    @AfterEach
    void resetHooks() {
        hooks.reset();
    }

    @Test
    void lifecycleMutationsRecordExactOutboxEventsAndSkipReplayNoOpAndRepeatedDelete() throws Exception {
        UUID categoryId = createCategory("outbox-cat-1", "Peripherals");

        // 1. POST /products -> ProductCreated (aggregateVersion = 0)
        CreateProductRequest createReq = new CreateProductRequest(
                "OUTBOX-01", "Mechanical Keyboard", "Tactile", 12999L, "USD", categoryId
        );
        ResponseEntity<ProductResponse> createResp = postJson("/products", "ob-create-1", createReq, ProductResponse.class);
        assertThat(createResp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        UUID productId = createResp.getBody().id();

        // Replay POST -> 0 additional outbox events
        ResponseEntity<ProductResponse> createReplay = postJson("/products", "ob-create-1", createReq, ProductResponse.class);
        assertThat(createReplay.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(outboxEventRepository.countByPublishedAtIsNull()).isEqualTo(1L);

        // 2. PUT /products/{id} with actual change -> ProductUpdated (aggregateVersion = 1)
        UpdateProductRequest updateReq = new UpdateProductRequest(
                "OUTBOX-01", "Mechanical Keyboard Pro", "Updated switches", 14999L, "USD", categoryId, 0L
        );
        ResponseEntity<ProductResponse> updateResp = putJson("/products/" + productId, "ob-upd-1", updateReq, ProductResponse.class);
        assertThat(updateResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(updateResp.getBody().version()).isEqualTo(1L);

        // Replay PUT -> 0 additional outbox events
        ResponseEntity<ProductResponse> updateReplay = putJson("/products/" + productId, "ob-upd-1", updateReq, ProductResponse.class);
        assertThat(updateReplay.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(outboxEventRepository.countByPublishedAtIsNull()).isEqualTo(2L);

        // 3. No-op PUT with identical canonical fields and current version 1 -> 200 OK, version stays 1, 0 new events
        UpdateProductRequest noOpReq = new UpdateProductRequest(
                "  outbox-01  ", "  Mechanical Keyboard Pro  ", "Updated switches", 14999L, "usd", categoryId, 1L
        );
        ResponseEntity<ProductResponse> noOpResp = putJson("/products/" + productId, "ob-noop-1", noOpReq, ProductResponse.class);
        assertThat(noOpResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(noOpResp.getBody().version()).isEqualTo(1L);
        assertThat(outboxEventRepository.countByPublishedAtIsNull()).isEqualTo(2L);

        // 4. DELETE /products/{id} -> ProductDeactivated (aggregateVersion = 2)
        ResponseEntity<String> delResp = deleteWithKey("/products/" + productId, "ob-del-1", String.class);
        assertThat(delResp.getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);

        // Replay DELETE & new-key repeated DELETE on INACTIVE -> 0 additional outbox events
        assertThat(deleteWithKey("/products/" + productId, "ob-del-1", String.class).getStatusCode())
                .isEqualTo(HttpStatus.NO_CONTENT);
        assertThat(deleteWithKey("/products/" + productId, "ob-del-2", String.class).getStatusCode())
                .isEqualTo(HttpStatus.NO_CONTENT);

        List<OutboxEventEntity> events = outboxEventRepository.findByAggregateIdOrderByCreatedAtAscIdAsc(productId);
        assertThat(events).hasSize(3);
        assertThat(events).extracting(OutboxEventEntity::getEventType).containsExactly(
                CatalogEventContract.EVENT_PRODUCT_CREATED,
                CatalogEventContract.EVENT_PRODUCT_UPDATED,
                CatalogEventContract.EVENT_PRODUCT_DEACTIVATED
        );
        assertThat(events).allSatisfy(e -> {
            assertThat(e.getAggregateType()).isEqualTo(CatalogEventContract.AGGREGATE_TYPE_PRODUCT);
            assertThat(e.getAggregateId()).isEqualTo(productId);
            assertThat(e.getPublishedAt()).isNull();
        });

        EventEnvelope<ProductEventPayload> createdEnv = parseEnvelope(events.get(0));
        EventEnvelope<ProductEventPayload> updatedEnv = parseEnvelope(events.get(1));
        EventEnvelope<ProductEventPayload> deactivatedEnv = parseEnvelope(events.get(2));

        assertThat(createdEnv.eventId()).isEqualTo(events.get(0).getId());
        assertThat(createdEnv.payload().aggregateVersion()).isEqualTo(0L);
        assertThat(createdEnv.payload().product().priceCents()).isEqualTo(12999L);

        assertThat(updatedEnv.eventId()).isEqualTo(events.get(1).getId());
        assertThat(updatedEnv.payload().aggregateVersion()).isEqualTo(1L);
        assertThat(updatedEnv.payload().product().name()).isEqualTo("Mechanical Keyboard Pro");
        assertThat(updatedEnv.payload().product().priceCents()).isEqualTo(14999L);

        assertThat(deactivatedEnv.eventId()).isEqualTo(events.get(2).getId());
        assertThat(deactivatedEnv.payload().aggregateVersion()).isEqualTo(2L);
        assertThat(deactivatedEnv.payload().product().status()).isEqualTo("INACTIVE");

        // Verify PostgreSQL JSONB stores eventId matching outbox_event.id
        String storedEventId = jdbcTemplate.queryForObject(
                "SELECT payload->>'eventId' FROM outbox_event WHERE id = ?",
                String.class,
                events.get(0).getId()
        );
        assertThat(storedEventId).isEqualTo(events.get(0).getId().toString());
    }

    @Test
    void failedRequestsRecordZeroOutboxEvents() {
        UUID categoryId = createCategory("outbox-cat-err", "Audio");

        // Validation error (400)
        assertThat(postJson("/products", "ob-err-val",
                new CreateProductRequest(" ", "", "", -1L, "USD", categoryId), JsonNode.class).getStatusCode())
                .isEqualTo(HttpStatus.BAD_REQUEST);

        // Missing category (404)
        assertThat(postJson("/products", "ob-err-cat",
                new CreateProductRequest("ERR-01", "Item", "", 100L, "USD", UUID.randomUUID()), JsonNode.class).getStatusCode())
                .isEqualTo(HttpStatus.NOT_FOUND);

        // Valid create -> 1 event
        ProductResponse created = postJson("/products", "ob-ok-1",
                new CreateProductRequest("ERR-02", "Item", "", 100L, "USD", categoryId), ProductResponse.class).getBody();
        assertThat(outboxEventRepository.count()).isEqualTo(1L);

        // Duplicate SKU (409) -> still 1 event
        assertThat(postJson("/products", "ob-err-dup",
                new CreateProductRequest("ERR-02", "Dup", "", 200L, "USD", categoryId), JsonNode.class).getStatusCode())
                .isEqualTo(HttpStatus.CONFLICT);

        // Stale version PUT (409) -> still 1 event
        assertThat(putJson("/products/" + created.id(), "ob-err-stale",
                new UpdateProductRequest("ERR-02", "Stale", "", 200L, "USD", categoryId, 99L), JsonNode.class).getStatusCode())
                .isEqualTo(HttpStatus.CONFLICT);

        assertThat(outboxEventRepository.count()).isEqualTo(1L);
    }

    @Test
    void outboxServiceEnforcesMandatoryTransactionBoundary() {
        ProductEntity detached = new ProductEntity(
                UUID.randomUUID(), "MAND-01", "NoTx", "", 100L, "USD", UUID.randomUUID(), ProductStatus.ACTIVE, Instant.now()
        );

        assertThatThrownBy(() -> outboxService.recordProductEvent(CatalogEventContract.EVENT_PRODUCT_CREATED, detached))
                .isInstanceOf(IllegalTransactionStateException.class);

        assertThat(outboxEventRepository.count()).isZero();
    }

    @Test
    void failureAfterOutboxFlushRollsBackProductOutboxAndIdempotencyAtomically() {
        UUID categoryId = createCategory("outbox-cat-rb", "Storage");
        String key = "ob-atomic-rb-1";
        CreateProductRequest request = new CreateProductRequest(
                "RB-SSD-1", "NVMe 2TB", "Gen4", 15900L, "USD", categoryId
        );

        // Product AND outbox_event both flush inside the transaction; fail right before markCompleted/commit
        hooks.failOnMarkCompletedKey = key;

        ResponseEntity<JsonNode> failedResp = postJson("/products", key, request, JsonNode.class);
        assertThat(failedResp.getStatusCode()).isEqualTo(HttpStatus.INTERNAL_SERVER_ERROR);

        assertThat(countRows("product")).isZero();
        assertThat(countRows("outbox_event")).isZero();
        assertThat(countIdempotencyRows(key, "CREATE_PRODUCT")).isZero();

        // Retry after clearing failure succeeds atomically with 1 product, 1 outbox_event, 1 idempotency_key
        hooks.reset();
        ResponseEntity<ProductResponse> retryResp = postJson("/products", key, request, ProductResponse.class);
        assertThat(retryResp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(countRows("product")).isEqualTo(1);
        assertThat(countRows("outbox_event")).isEqualTo(1);
        assertThat(countIdempotencyRows(key, "CREATE_PRODUCT")).isEqualTo(1);
    }

    private EventEnvelope<ProductEventPayload> parseEnvelope(OutboxEventEntity entity) throws Exception {
        return objectMapper.readValue(entity.getPayload(), new TypeReference<>() {});
    }

    private UUID createCategory(String key, String name) {
        ResponseEntity<CategoryResponse> resp = postJson(
                "/categories", key, new CreateCategoryRequest(name, null), CategoryResponse.class
        );
        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        return resp.getBody().id();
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

    static class FailureHooks {
        volatile String failOnMarkCompletedKey;

        void reset() {
            failOnMarkCompletedKey = null;
        }
    }

    @TestConfiguration
    static class OutboxFailureHooksConfig {

        @Bean
        FailureHooks outboxFailureHooks() {
            return new FailureHooks();
        }

        @Bean
        static BeanPostProcessor outboxFailureProxyPostProcessor(FailureHooks hooks) {
            return new BeanPostProcessor() {
                @Override
                public Object postProcessAfterInitialization(Object bean, String beanName) throws BeansException {
                    if (bean instanceof IdempotencyKeyRepository delegate) {
                        return Proxy.newProxyInstance(
                                IdempotencyKeyRepository.class.getClassLoader(),
                                new Class<?>[]{IdempotencyKeyRepository.class},
                                (proxy, method, args) -> {
                                    if ("markCompleted".equals(method.getName())
                                            && args != null && args.length >= 1
                                            && hooks.failOnMarkCompletedKey != null
                                            && hooks.failOnMarkCompletedKey.equals(args[0])) {
                                        throw new IllegalStateException("Simulated pre-commit failure after outbox flush");
                                    }
                                    try {
                                        return method.invoke(delegate, args);
                                    } catch (InvocationTargetException ex) {
                                        throw ex.getTargetException();
                                    }
                                }
                        );
                    }
                    return bean;
                }
            };
        }
    }
}
