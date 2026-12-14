package com.flashcart.catalog;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.catalog.api.dto.CategoryResponse;
import com.flashcart.catalog.api.dto.CreateCategoryRequest;
import com.flashcart.catalog.api.dto.CreateProductRequest;
import com.flashcart.catalog.api.dto.ProductResponse;
import com.flashcart.catalog.domain.OutboxEventEntity;
import com.flashcart.catalog.outbox.OutboxMetrics;
import com.flashcart.catalog.outbox.OutboxRelayBatchProcessor;
import com.flashcart.catalog.repository.IdempotencyKeyRepository;
import com.flashcart.catalog.repository.OutboxEventRepository;
import com.flashcart.common.event.EventEnvelope;
import com.flashcart.common.event.catalog.CatalogEventContract;
import com.flashcart.common.event.catalog.ProductEventPayload;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.RepeatedTest;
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
import org.springframework.context.annotation.Primary;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@TestPropertySource(properties = {
        "flashcart.outbox.relay.enabled=false",
        "flashcart.outbox.relay.batch-size=2",
        "flashcart.outbox.relay.send-timeout-ms=5000",
        "flashcart.outbox.topic.auto-create=true",
        "spring.kafka.admin.auto-create=true"
})
@Import(CatalogOutboxReliabilityIntegrationTest.ReliabilityTestConfig.class)
@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class CatalogOutboxReliabilityIntegrationTest {

    private static final long TIMEOUT_SECONDS = 10L;
    private static final Duration POLL_TIMEOUT = Duration.ofSeconds(12);

    @Container
    @ServiceConnection
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16.16-alpine");

    @Container
    @ServiceConnection
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.9.2");

    private final TestRestTemplate restTemplate;
    private final JdbcTemplate jdbcTemplate;
    private final OutboxEventRepository outboxEventRepository;
    private final OutboxRelayBatchProcessor batchProcessor;
    private final MeterRegistry meterRegistry;
    private final ObjectMapper objectMapper;
    private final ReliabilityHooks hooks;

    @Autowired
    CatalogOutboxReliabilityIntegrationTest(
            TestRestTemplate restTemplate,
            JdbcTemplate jdbcTemplate,
            OutboxEventRepository outboxEventRepository,
            OutboxRelayBatchProcessor batchProcessor,
            MeterRegistry meterRegistry,
            ObjectMapper objectMapper,
            ReliabilityHooks hooks
    ) {
        this.restTemplate = restTemplate;
        this.jdbcTemplate = jdbcTemplate;
        this.outboxEventRepository = outboxEventRepository;
        this.batchProcessor = batchProcessor;
        this.meterRegistry = meterRegistry;
        this.objectMapper = objectMapper;
        this.hooks = hooks;
    }

    @BeforeEach
    void cleanDatabaseAndHooks() {
        hooks.reset();
        jdbcTemplate.execute("TRUNCATE TABLE outbox_event, product, category, idempotency_key RESTART IDENTITY CASCADE");
    }

    @AfterEach
    void resetHooks() {
        hooks.reset();
    }

    @Test
    void brokerAckFollowedByPostgresRollbackProducesAtLeastOnceDuplicateWithIdenticalEventId() throws Exception {
        UUID categoryId = createCategory("rel-cat-ack", "Keyboards");
        ProductResponse product = createProduct("rel-prod-ack", "ACK-RB-1", "Keyboard", 9900L, categoryId);

        List<OutboxEventEntity> pending = outboxEventRepository.findByAggregateIdOrderByCreatedAtAscIdAsc(product.id());
        assertThat(pending).hasSize(1);
        UUID expectedEventId = pending.getFirst().getId();

        // Verify pending gauge and oldest pending age gauge while event is unpublished
        assertThat(meterRegistry.get(OutboxMetrics.METRIC_PENDING).gauge().value()).isEqualTo(1.0);
        assertThat(meterRegistry.get(OutboxMetrics.METRIC_OLDEST_PENDING_AGE).gauge().value()).isGreaterThanOrEqualTo(0.0);

        double publishedBefore = counterValue(OutboxMetrics.METRIC_PUBLISHED, CatalogEventContract.EVENT_PRODUCT_CREATED);

        // Let real Kafka acknowledge the send, then fail right before PostgreSQL commits published_at
        hooks.afterRealSend = record -> TransactionSynchronizationManager.registerSynchronization(
                new TransactionSynchronization() {
                    @Override
                    public void beforeCommit(boolean readOnly) {
                        throw new DataAccessResourceFailureException("Simulated DB commit failure after Kafka ack");
                    }
                }
        );

        assertThatThrownBy(batchProcessor::publishNextBatch)
                .isInstanceOf(DataAccessResourceFailureException.class)
                .hasMessageContaining("Simulated DB commit failure after Kafka ack");

        // PostgreSQL rolled back: published_at stays NULL and committed published counter did NOT increment
        OutboxEventEntity afterRollback = outboxEventRepository.findById(expectedEventId).orElseThrow();
        assertThat(afterRollback.getPublishedAt()).isNull();
        assertThat(counterValue(OutboxMetrics.METRIC_PUBLISHED, CatalogEventContract.EVENT_PRODUCT_CREATED) - publishedBefore)
                .isEqualTo(0.0);

        // Retry without failure injection: publishes again and commits published_at
        hooks.reset();
        int retried = batchProcessor.publishNextBatch();
        assertThat(retried).isEqualTo(1);

        OutboxEventEntity afterRetry = outboxEventRepository.findById(expectedEventId).orElseThrow();
        assertThat(afterRetry.getPublishedAt()).isNotNull();
        assertThat(counterValue(OutboxMetrics.METRIC_PUBLISHED, CatalogEventContract.EVENT_PRODUCT_CREATED) - publishedBefore)
                .isEqualTo(1.0);
        assertThat(meterRegistry.get(OutboxMetrics.METRIC_PENDING).gauge().value()).isEqualTo(0.0);
        assertThat(meterRegistry.get(OutboxMetrics.METRIC_OLDEST_PENDING_AGE).gauge().value()).isEqualTo(0.0);

        // Consume both Kafka records: proves at-least-once delivery with identical eventId, key, and payload
        List<ConsumerRecord<String, String>> consumed = consumeRecordsForKey(product.id().toString(), 2, POLL_TIMEOUT);
        assertThat(consumed).hasSize(2);
        assertThat(headerValue(consumed.get(0), "eventId")).isEqualTo(expectedEventId.toString());
        assertThat(headerValue(consumed.get(1), "eventId")).isEqualTo(expectedEventId.toString());
        assertThat(consumed.get(0).key()).isEqualTo(product.id().toString());
        assertThat(consumed.get(1).key()).isEqualTo(product.id().toString());

        EventEnvelope<ProductEventPayload> env1 = objectMapper.readValue(consumed.get(0).value(), new TypeReference<>() {});
        EventEnvelope<ProductEventPayload> env2 = objectMapper.readValue(consumed.get(1).value(), new TypeReference<>() {});
        assertThat(env1).isEqualTo(env2);
        assertThat(env1.eventId()).isEqualTo(expectedEventId);
    }

    @Test
    void partialBatchFailureCommitsAckedPrefixLeavesRemainingPendingAndRetriesCleanly() throws Exception {
        UUID categoryId = createCategory("rel-cat-partial", "Mice");
        ProductResponse p1 = createProduct("rel-p1", "PART-01", "Mouse 1", 2500L, categoryId);
        ProductResponse p2 = createProduct("rel-p2", "PART-02", "Mouse 2", 3500L, categoryId);
        ProductResponse p3 = createProduct("rel-p3", "PART-03", "Mouse 3", 4500L, categoryId);

        // batch-size is 2: allow 1st send to succeed against real Kafka, fail 2nd send
        double publishedBefore = counterValue(OutboxMetrics.METRIC_PUBLISHED, CatalogEventContract.EVENT_PRODUCT_CREATED);
        double failedBefore = counterValue(OutboxMetrics.METRIC_PUBLISH_FAILED, CatalogEventContract.EVENT_PRODUCT_CREATED);

        AtomicInteger sendAttempts = new AtomicInteger(0);
        hooks.sendInterceptor = record -> {
            if (sendAttempts.incrementAndGet() == 2) {
                CompletableFuture<SendResult<String, String>> failed = new CompletableFuture<>();
                failed.completeExceptionally(new RuntimeException("Injected Kafka failure on 2nd event"));
                return failed;
            }
            return null; // delegate to real Kafka
        };

        int firstBatchPublished = batchProcessor.publishNextBatch();
        assertThat(firstBatchPublished).isEqualTo(1);

        // p1 is published; p2 and p3 remain pending
        assertThat(outboxEventRepository.countByPublishedAtIsNull()).isEqualTo(2L);
        assertThat(outboxEventRepository.findByAggregateIdOrderByCreatedAtAscIdAsc(p1.id()).getFirst().getPublishedAt())
                .isNotNull();
        assertThat(outboxEventRepository.findByAggregateIdOrderByCreatedAtAscIdAsc(p2.id()).getFirst().getPublishedAt())
                .isNull();
        assertThat(outboxEventRepository.findByAggregateIdOrderByCreatedAtAscIdAsc(p3.id()).getFirst().getPublishedAt())
                .isNull();
        assertThat(counterValue(OutboxMetrics.METRIC_PUBLISHED, CatalogEventContract.EVENT_PRODUCT_CREATED) - publishedBefore)
                .isEqualTo(1.0);
        assertThat(counterValue(OutboxMetrics.METRIC_PUBLISH_FAILED, CatalogEventContract.EVENT_PRODUCT_CREATED) - failedBefore)
                .isEqualTo(1.0);

        // Retry with healthy Kafka publishes the remaining 2 events (p2 and p3)
        hooks.reset();
        int secondBatchPublished = batchProcessor.publishNextBatch();
        assertThat(secondBatchPublished).isEqualTo(2);
        assertThat(outboxEventRepository.countByPublishedAtIsNull()).isZero();
        assertThat(counterValue(OutboxMetrics.METRIC_PUBLISHED, CatalogEventContract.EVENT_PRODUCT_CREATED) - publishedBefore)
                .isEqualTo(3.0);

        Set<String> expectedKeys = Set.of(p1.id().toString(), p2.id().toString(), p3.id().toString());
        List<ConsumerRecord<String, String>> consumed = consumeRecordsForKeys(expectedKeys, 3, POLL_TIMEOUT);
        assertThat(consumed).hasSize(3);
        assertThat(consumed.stream().map(ConsumerRecord::key).collect(Collectors.toSet()))
                .containsExactlyInAnyOrderElementsOf(expectedKeys);
    }

    @RepeatedTest(3)
    void concurrentRelayWorkersClaimDisjointRowsViaSkipLockedAndPublishAllWithoutDuplicates() throws Exception {
        UUID categoryId = createCategory("rel-cat-conc", "Monitors");
        ProductResponse p1 = createProduct("conc-p1", "SKIP-01", "Mon 1", 10000L, categoryId);
        ProductResponse p2 = createProduct("conc-p2", "SKIP-02", "Mon 2", 20000L, categoryId);
        ProductResponse p3 = createProduct("conc-p3", "SKIP-03", "Mon 3", 30000L, categoryId);
        ProductResponse p4 = createProduct("conc-p4", "SKIP-04", "Mon 4", 40000L, categoryId);

        // batch-size=2 with 4 pending events:
        // Worker 1 claims 2 rows and holds its FOR UPDATE SKIP LOCKED locks while Worker 2 claims the other 2 rows!
        CountDownLatch worker1HoldingLocks = new CountDownLatch(1);
        CountDownLatch worker2ClaimedDisjoint = new CountDownLatch(1);
        AtomicInteger workerCount = new AtomicInteger(0);
        List<String> sentEventIds = new CopyOnWriteArrayList<>();

        hooks.afterRealSend = record -> {
            sentEventIds.add(headerValue(record, "eventId"));
            int call = workerCount.incrementAndGet();
            if (call == 1) {
                worker1HoldingLocks.countDown();
                awaitLatch(worker2ClaimedDisjoint);
            } else if (call == 2) {
                worker2ClaimedDisjoint.countDown();
            }
        };

        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<Integer> f1 = pool.submit(batchProcessor::publishNextBatch);
            Future<Integer> f2 = pool.submit(() -> {
                awaitLatch(worker1HoldingLocks);
                return batchProcessor.publishNextBatch();
            });

            int publishedBy1 = f1.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            int publishedBy2 = f2.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            assertThat(publishedBy1).isEqualTo(2);
            assertThat(publishedBy2).isEqualTo(2);
        } finally {
            shutdownPool(pool);
        }

        // All 4 rows published with 4 distinct eventIds (zero overlap, zero pending)
        assertThat(sentEventIds).hasSize(4);
        assertThat(sentEventIds).doesNotHaveDuplicates();
        assertThat(outboxEventRepository.countByPublishedAtIsNull()).isZero();

        Set<String> expectedKeys = Set.of(p1.id().toString(), p2.id().toString(), p3.id().toString(), p4.id().toString());
        List<ConsumerRecord<String, String>> consumed = consumeRecordsForKeys(expectedKeys, 4, POLL_TIMEOUT);
        assertThat(consumed).hasSize(4);
        assertThat(consumed.stream().map(ConsumerRecord::key).collect(Collectors.toSet()))
                .containsExactlyInAnyOrderElementsOf(expectedKeys);
    }

    @Test
    void atomicBusinessRollbackProducesZeroKafkaEventsZeroRecordedMetricDeltaAndCleanRetry() throws Exception {
        UUID categoryId = createCategory("rel-cat-bizrb", "Storage");
        String key = "biz-rb-key-1";
        CreateProductRequest request = new CreateProductRequest(
                "BIZ-RB-1", "NVMe Drive", "Gen4", 12000L, "USD", categoryId
        );

        double recordedBefore = counterValue(OutboxMetrics.METRIC_RECORDED, CatalogEventContract.EVENT_PRODUCT_CREATED);

        // Fail after BOTH product and outbox_event have been flushed, right before markCompleted/commit
        hooks.failOnMarkCompletedKey = key;
        ResponseEntity<JsonNode> failed = postJson("/products", key, request, JsonNode.class);
        assertThat(failed.getStatusCode()).isEqualTo(HttpStatus.INTERNAL_SERVER_ERROR);

        assertThat(countRows("product")).isZero();
        assertThat(countRows("outbox_event")).isZero();
        assertThat(countIdempotencyRows(key, "CREATE_PRODUCT")).isZero();
        assertThat(counterValue(OutboxMetrics.METRIC_RECORDED, CatalogEventContract.EVENT_PRODUCT_CREATED) - recordedBefore)
                .isEqualTo(0.0);
        assertThat(batchProcessor.publishNextBatch()).isZero();

        // Retry with same key succeeds atomically and publishes exactly 1 Kafka event
        hooks.reset();
        ResponseEntity<ProductResponse> retried = postJson("/products", key, request, ProductResponse.class);
        assertThat(retried.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        UUID productId = retried.getBody().id();

        assertThat(counterValue(OutboxMetrics.METRIC_RECORDED, CatalogEventContract.EVENT_PRODUCT_CREATED) - recordedBefore)
                .isEqualTo(1.0);
        assertThat(batchProcessor.publishNextBatch()).isEqualTo(1);

        List<ConsumerRecord<String, String>> consumed = consumeRecordsForKey(productId.toString(), 1, POLL_TIMEOUT);
        assertThat(consumed).hasSize(1);
        assertThat(headerValue(consumed.getFirst(), "eventType")).isEqualTo(CatalogEventContract.EVENT_PRODUCT_CREATED);
    }

    private List<ConsumerRecord<String, String>> consumeRecordsForKey(String key, int expectedCount, Duration timeout) {
        return consumeRecordsForKeys(Set.of(key), expectedCount, timeout);
    }

    private List<ConsumerRecord<String, String>> consumeRecordsForKeys(Set<String> keys, int expectedCount, Duration timeout) {
        Map<String, Object> props = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "outbox-rel-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class
        );
        List<ConsumerRecord<String, String>> matched = new ArrayList<>();
        Instant deadline = Instant.now().plus(timeout);
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(CatalogEventContract.TOPIC_PRODUCT_V1));
            while (matched.size() < expectedCount && Instant.now().isBefore(deadline)) {
                ConsumerRecords<String, String> polled = consumer.poll(Duration.ofMillis(200));
                for (ConsumerRecord<String, String> rec : polled) {
                    if (keys.contains(rec.key())) {
                        matched.add(rec);
                    }
                }
            }
        }
        return matched;
    }

    private double counterValue(String name, String eventType) {
        Counter counter = meterRegistry.find(name).tag("eventType", eventType).counter();
        return counter != null ? counter.count() : 0.0;
    }

    private String headerValue(ConsumerRecord<String, String> record, String key) {
        return new String(record.headers().lastHeader(key).value(), StandardCharsets.UTF_8);
    }

    private String headerValue(ProducerRecord<String, String> record, String key) {
        return new String(record.headers().lastHeader(key).value(), StandardCharsets.UTF_8);
    }

    private UUID createCategory(String key, String name) {
        ResponseEntity<CategoryResponse> resp = postJson(
                "/categories", key, new CreateCategoryRequest(name, null), CategoryResponse.class
        );
        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        return resp.getBody().id();
    }

    private ProductResponse createProduct(String key, String sku, String name, long priceCents, UUID categoryId) {
        ResponseEntity<ProductResponse> resp = postJson(
                "/products", key, new CreateProductRequest(sku, name, "", priceCents, "USD", categoryId), ProductResponse.class
        );
        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        return resp.getBody();
    }

    private <T> ResponseEntity<T> postJson(String path, String idempotencyKey, Object body, Class<T> responseType) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("Idempotency-Key", idempotencyKey);
        return restTemplate.exchange(path, HttpMethod.POST, new HttpEntity<>(body, headers), responseType);
    }

    private int countRows(String table) {
        Integer count = jdbcTemplate.queryForObject("SELECT count(*) FROM " + table, Integer.class);
        return count != null ? count : 0;
    }

    private int countIdempotencyRows(String key, String operation) {
        Integer count = jdbcTemplate.queryForObject(
                "SELECT count(*) FROM idempotency_key WHERE key = ? AND operation = ?",
                Integer.class, key, operation
        );
        return count != null ? count : 0;
    }

    private void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Timed out waiting for synchronization latch");
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted waiting for synchronization latch", ex);
        }
    }

    private void shutdownPool(ExecutorService pool) throws InterruptedException {
        pool.shutdown();
        if (!pool.awaitTermination(TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
            pool.shutdownNow();
        }
    }

    static class ReliabilityHooks {
        volatile Function<ProducerRecord<String, String>, CompletableFuture<SendResult<String, String>>> sendInterceptor;
        volatile java.util.function.Consumer<ProducerRecord<String, String>> afterRealSend;
        volatile String failOnMarkCompletedKey;

        void reset() {
            sendInterceptor = null;
            afterRealSend = null;
            failOnMarkCompletedKey = null;
        }
    }

    @TestConfiguration
    static class ReliabilityTestConfig {

        @Bean
        ReliabilityHooks reliabilityHooks() {
            return new ReliabilityHooks();
        }

        @Bean
        @Primary
        KafkaTemplate<String, String> hookedKafkaTemplate(
                ProducerFactory<String, String> producerFactory,
                ReliabilityHooks hooks
        ) {
            return new KafkaTemplate<>(producerFactory) {
                @Override
                public CompletableFuture<SendResult<String, String>> send(ProducerRecord<String, String> record) {
                    var interceptor = hooks.sendInterceptor;
                    if (interceptor != null) {
                        CompletableFuture<SendResult<String, String>> override = interceptor.apply(record);
                        if (override != null) {
                            return override;
                        }
                    }
                    CompletableFuture<SendResult<String, String>> future = super.send(record);
                    var after = hooks.afterRealSend;
                    if (after != null) {
                        after.accept(record);
                    }
                    return future;
                }
            };
        }

        @Bean
        static BeanPostProcessor idempotencyFailurePostProcessor(ReliabilityHooks hooks) {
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
                                        throw new IllegalStateException("Simulated pre-commit failure after product and outbox flush");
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
