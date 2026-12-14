package com.flashcart.search;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.Refresh;
import co.elastic.clients.elasticsearch._types.VersionType;
import co.elastic.clients.elasticsearch.core.GetResponse;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.common.event.EventEnvelope;
import com.flashcart.common.event.catalog.CatalogEventContract;
import com.flashcart.common.event.catalog.ProductEventPayload;
import com.flashcart.common.event.catalog.ProductSnapshot;
import com.flashcart.search.api.controller.AdminReindexController;
import com.flashcart.search.index.ElasticsearchIndexBootstrapper;
import com.flashcart.search.index.ProductDocument;
import com.flashcart.search.reindex.CatalogExportBatch;
import com.flashcart.search.reindex.CatalogExportClient;
import com.flashcart.search.reindex.CatalogExportCounts;
import com.flashcart.search.reindex.CatalogExportItem;
import com.flashcart.search.reindex.ReindexJobStatus;
import com.flashcart.search.reindex.ReindexJobStore;
import com.flashcart.search.reindex.ReindexState;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "spring.main.allow-bean-definition-overriding=true"
)
@AutoConfigureObservability
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class ReindexIntegrationTest {

    private static final String ADMIN_TOKEN = "test-admin-reindex-token";
    private static final String TEST_TOPIC = "catalog.product.v1.reindex-it";
    private static final String TEST_DLT_TOPIC = "catalog.product.v1.reindex-it.dlt";
    private static final String TEST_ALIAS = "products_reindex_it";
    private static final String TEST_PRIMARY_INDEX = "products_reindex_it_v1";

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", SearchTestContainers.KAFKA::getBootstrapServers);
        registry.add("spring.kafka.listener.auto-startup", () -> "true");
        registry.add("spring.kafka.admin.auto-create", () -> "true");
        registry.add("spring.kafka.consumer.group-id", () -> "search-reindex-it-" + UUID.randomUUID());
        registry.add("flashcart.search.elasticsearch.uris", () -> "http://" + SearchTestContainers.ELASTICSEARCH.getHttpHostAddress());
        registry.add("flashcart.search.bootstrap.enabled", () -> "true");
        registry.add("flashcart.search.index.alias", () -> TEST_ALIAS);
        registry.add("flashcart.search.index.primary-index", () -> TEST_PRIMARY_INDEX);
        registry.add("flashcart.search.kafka.topic", () -> TEST_TOPIC);
        registry.add("flashcart.search.kafka.dlt-topic", () -> TEST_DLT_TOPIC);
        registry.add("flashcart.search.kafka.recovery.enabled", () -> "false");
        registry.add("flashcart.search.admin.token", () -> ADMIN_TOKEN);
        registry.add("flashcart.search.reindex.batch-size", () -> "5");
        registry.add("flashcart.search.reindex.job-index", () -> ".flashcart_reindex_jobs_it");
    }

    @TestConfiguration
    static class StubCatalogExportConfig {

        @Bean
        @Primary
        InMemoryCatalogExportClient inMemoryCatalogExportClient() {
            return new InMemoryCatalogExportClient();
        }
    }

    static class InMemoryCatalogExportClient implements CatalogExportClient {

        private final Map<UUID, CatalogExportItem> store = new ConcurrentHashMap<>();
        private final AtomicBoolean failExport = new AtomicBoolean(false);
        private volatile CountDownLatch pauseOnFirstBatch;
        private volatile CountDownLatch resumeBatch;

        void reset() {
            store.clear();
            failExport.set(false);
            pauseOnFirstBatch = null;
            resumeBatch = null;
        }

        void put(CatalogExportItem item) {
            store.put(item.id(), item);
        }

        void setFailExport(boolean fail) {
            failExport.set(fail);
        }

        void configurePause(CountDownLatch onFirstBatch, CountDownLatch resume) {
            this.pauseOnFirstBatch = onFirstBatch;
            this.resumeBatch = resume;
        }

        @Override
        public CatalogExportBatch exportBatch(UUID afterId, int limit) {
            if (failExport.get()) {
                throw new IllegalStateException("Simulated catalog-service export outage");
            }
            if (afterId == null && pauseOnFirstBatch != null && resumeBatch != null) {
                pauseOnFirstBatch.countDown();
                try {
                    resumeBatch.await(15, TimeUnit.SECONDS);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                }
                pauseOnFirstBatch = null;
            }
            List<CatalogExportItem> sorted = store.values().stream()
                    .sorted(Comparator.comparing(CatalogExportItem::id))
                    .filter(item -> afterId == null || item.id().compareTo(afterId) > 0)
                    .limit(limit)
                    .toList();
            UUID nextAfterId = sorted.isEmpty() ? null : sorted.getLast().id();
            boolean hasMore = sorted.size() == limit;
            return new CatalogExportBatch(sorted, nextAfterId, hasMore);
        }

        @Override
        public CatalogExportCounts fetchCounts() {
            if (failExport.get()) {
                throw new IllegalStateException("Simulated catalog-service counts outage");
            }
            long active = store.values().stream().filter(i -> "ACTIVE".equals(i.status())).count();
            long inactive = store.values().stream().filter(i -> "INACTIVE".equals(i.status())).count();
            return new CatalogExportCounts(active + inactive, active, inactive);
        }
    }

    @Autowired
    private InMemoryCatalogExportClient catalogClient;

    @Autowired
    private ElasticsearchClient elasticsearchClient;

    @Autowired
    private ElasticsearchIndexBootstrapper bootstrapper;

    @Autowired
    private ReindexJobStore jobStore;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    @BeforeEach
    void resetStub() {
        catalogClient.reset();
    }

    @Test
    void enforcesFailClosedAdminTokenAndHandlesBackfillConcurrentEventsContinuousSearchAndRepeatedReindex() throws Exception {
        // 1. Fail-closed admin auth check
        ResponseEntity<String> unauthorized = restTemplate.postForEntity("/admin/reindex", null, String.class);
        assertThat(unauthorized.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);

        // 2. Prepare 12 catalog products including 2 pre-outbox INACTIVE products (never in Kafka)
        UUID categoryId = UUID.randomUUID();
        Instant now = Instant.now();
        UUID preOutboxInactiveId = UUID.randomUUID();
        UUID concurrentUpdateId = UUID.randomUUID();
        UUID concurrentDeactivateId = UUID.randomUUID();

        catalogClient.put(exportItem(preOutboxInactiveId, "PRE-INACTIVE-1", "Historical Retired Item",
                "Pre-outbox inactive product", 5000L, categoryId, "INACTIVE", 2L, now));
        catalogClient.put(exportItem(concurrentUpdateId, "CONC-UPD-1", "Original Title",
                "Original description", 8000L, categoryId, "ACTIVE", 0L, now));
        catalogClient.put(exportItem(concurrentDeactivateId, "CONC-DEL-1", "Will Be Deactivated",
                "Active at export start", 6000L, categoryId, "ACTIVE", 0L, now));

        for (int i = 0; i < 9; i++) {
            UUID id = UUID.randomUUID();
            catalogClient.put(exportItem(id, "BACKFILL-" + i, "Mechanical Keyboard " + i,
                    "Backfilled item " + i, 10000L + i * 100L, categoryId, "ACTIVE", 0L, now));
        }

        // Seed 1 active product into current index so continuous GET /search always has hits before cutover
        String initialSourceIndex = bootstrapper.resolveCurrentAliasTargets().getFirst();
        elasticsearchClient.index(r -> r
                .index(initialSourceIndex)
                .id(concurrentUpdateId.toString())
                .version(1L)
                .versionType(VersionType.External)
                .refresh(Refresh.True)
                .document(catalogClient.store.get(concurrentUpdateId).toDocument()));

        // Pause backfill on first batch so we can inject concurrent Kafka events + concurrent POST /admin/reindex
        CountDownLatch backfillStarted = new CountDownLatch(1);
        CountDownLatch resumeBackfill = new CountDownLatch(1);
        catalogClient.configurePause(backfillStarted, resumeBackfill);

        // Start continuous GET /search traffic on background thread throughout entire reindex & alias switch
        AtomicBoolean keepSearching = new AtomicBoolean(true);
        AtomicInteger totalSearchRequests = new AtomicInteger(0);
        AtomicInteger failedSearchRequests = new AtomicInteger(0);
        ExecutorService searchLoadPool = Executors.newSingleThreadExecutor();
        Future<?> searchLoadFuture = searchLoadPool.submit(() -> {
            while (keepSearching.get()) {
                try {
                    ResponseEntity<String> resp = restTemplate.getForEntity("/search?q=Keyboard", String.class);
                    totalSearchRequests.incrementAndGet();
                    if (resp.getStatusCode() != HttpStatus.OK) {
                        failedSearchRequests.incrementAndGet();
                    }
                } catch (Exception ex) {
                    totalSearchRequests.incrementAndGet();
                    failedSearchRequests.incrementAndGet();
                }
            }
        });

        try {
            // 3. Trigger reindex #1 (with Idempotency-Key)
            String idemKey = "reindex-it-" + UUID.randomUUID();
            ResponseEntity<String> triggerResp = triggerReindex(idemKey);
            assertThat(triggerResp.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
            JsonNode jobJson = objectMapper.readTree(triggerResp.getBody());
            UUID jobId = UUID.fromString(jobJson.path("jobId").asText());
            String targetIndex1 = jobJson.path("targetIndex").asText();
            assertThat(targetIndex1).isNotEqualTo(initialSourceIndex);

            assertThat(backfillStarted.await(10, TimeUnit.SECONDS)).isTrue();

            // 4. Concurrent-job protection: a second POST /admin/reindex without matching key returns 409
            ResponseEntity<String> concurrentResp = triggerReindex(null);
            assertThat(concurrentResp.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);

            // Idempotency-Key replay returns the existing job without 409
            ResponseEntity<String> replayResp = triggerReindex(idemKey);
            assertThat(replayResp.getStatusCode()).isIn(HttpStatus.ACCEPTED, HttpStatus.OK);
            assertThat(objectMapper.readTree(replayResp.getBody()).path("jobId").asText()).isEqualTo(jobId.toString());

            // 5. Inject concurrent live Kafka events DURING dual-write (create, update, deactivate, and stale event!)
            UUID concurrentCreateId = UUID.randomUUID();
            CatalogExportItem createdItem = exportItem(concurrentCreateId, "CONC-NEW-1", "Live Created Keyboard",
                    "Created via Kafka during reindex", 14999L, categoryId, "ACTIVE", 0L, now.plusSeconds(1));
            catalogClient.put(createdItem);
            publishKafkaEvent(CatalogEventContract.EVENT_PRODUCT_CREATED, createdItem);

            CatalogExportItem updatedItem = exportItem(concurrentUpdateId, "CONC-UPD-1", "Live Updated Keyboard",
                    "Updated via Kafka to v2", 9500L, categoryId, "ACTIVE", 2L, now.plusSeconds(2));
            catalogClient.put(updatedItem);
            publishKafkaEvent(CatalogEventContract.EVENT_PRODUCT_UPDATED, updatedItem);

            CatalogExportItem deactivatedItem = exportItem(concurrentDeactivateId, "CONC-DEL-1", "Will Be Deactivated",
                    "Deactivated via Kafka to v1", 6000L, categoryId, "INACTIVE", 1L, now.plusSeconds(3));
            catalogClient.put(deactivatedItem);
            publishKafkaEvent(CatalogEventContract.EVENT_PRODUCT_DEACTIVATED, deactivatedItem);

            // Also publish a stale v1 update AFTER v2 for concurrentUpdateId
            CatalogExportItem staleItem = exportItem(concurrentUpdateId, "CONC-UPD-1", "Stale V1 Should Lose",
                    "Stale description", 1111L, categoryId, "ACTIVE", 1L, now.plusSeconds(1));
            publishKafkaEvent(CatalogEventContract.EVENT_PRODUCT_UPDATED, staleItem);

            // Wait until live Kafka consumer has dual-written the new/updated/deactivated docs into targetIndex1
            awaitCondition(() -> isDocAtVersion(targetIndex1, concurrentCreateId, 1L)
                    && isDocAtVersion(targetIndex1, concurrentUpdateId, 3L)
                    && isDocAtVersion(targetIndex1, concurrentDeactivateId, 2L), Duration.ofSeconds(15));

            // Resume backfill — older snapshot conflicts must be counted as benign 409s
            resumeBackfill.countDown();

            // Wait for reindex #1 to complete
            JsonNode completedJob = awaitJobTerminal(jobId, Duration.ofSeconds(20));
            assertThat(completedJob.path("state").asText()).isEqualTo(ReindexState.COMPLETED.name());
            assertThat(completedJob.path("reconciledCount").asLong()).isEqualTo(13L);
            assertThat(completedJob.path("targetTotal").asLong()).isEqualTo(13L);
            assertThat(completedJob.path("targetActive").asLong()).isEqualTo(11L);
            assertThat(completedJob.path("targetInactive").asLong()).isEqualTo(2L);

            // Verify alias switched atomically to targetIndex1 AND previous index is preserved
            assertThat(bootstrapper.resolveCurrentAliasTargets()).containsExactly(targetIndex1);
            assertThat(elasticsearchClient.indices().exists(r -> r.index(initialSourceIndex)).value()).isTrue();

            // Verify pre-outbox INACTIVE product, live update v2 (not stale v1), and live deactivation
            GetResponse<ProductDocument> preInactiveDoc = elasticsearchClient.get(
                    r -> r.index(TEST_ALIAS).id(preOutboxInactiveId.toString()), ProductDocument.class);
            assertThat(preInactiveDoc.found()).isTrue();
            assertThat(preInactiveDoc.source().status()).isEqualTo("INACTIVE");
            assertThat(preInactiveDoc.version()).isEqualTo(3L);

            GetResponse<ProductDocument> updatedDoc = elasticsearchClient.get(
                    r -> r.index(TEST_ALIAS).id(concurrentUpdateId.toString()), ProductDocument.class);
            assertThat(updatedDoc.source().name()).isEqualTo("Live Updated Keyboard");
            assertThat(updatedDoc.version()).isEqualTo(3L);

            GetResponse<ProductDocument> deactivatedDoc = elasticsearchClient.get(
                    r -> r.index(TEST_ALIAS).id(concurrentDeactivateId.toString()), ProductDocument.class);
            assertThat(deactivatedDoc.source().status()).isEqualTo("INACTIVE");
            assertThat(deactivatedDoc.version()).isEqualTo(2L);

            // 6. Failure recovery: export fails -> job FAILED, active alias stays on targetIndex1, dual-write reverted
            catalogClient.setFailExport(true);
            ResponseEntity<String> failingTrigger = triggerReindex(null);
            assertThat(failingTrigger.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
            UUID failedJobId = UUID.fromString(objectMapper.readTree(failingTrigger.getBody()).path("jobId").asText());
            String failedTargetIndex = objectMapper.readTree(failingTrigger.getBody()).path("targetIndex").asText();

            JsonNode failedJob = awaitJobTerminal(failedJobId, Duration.ofSeconds(15));
            assertThat(failedJob.path("state").asText()).isEqualTo(ReindexState.FAILED.name());
            assertThat(bootstrapper.resolveCurrentAliasTargets()).containsExactly(targetIndex1);
            assertThat(bootstrapper.resolveWriteIndices()).containsExactly(targetIndex1);

            // 7. Repeated reindexing after failure allocates next monotonic version (skipping failedTargetIndex)
            catalogClient.setFailExport(false);
            ResponseEntity<String> secondTrigger = triggerReindex(null);
            assertThat(secondTrigger.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
            UUID secondJobId = UUID.fromString(objectMapper.readTree(secondTrigger.getBody()).path("jobId").asText());
            String targetIndex2 = objectMapper.readTree(secondTrigger.getBody()).path("targetIndex").asText();
            assertThat(targetIndex2).isNotEqualTo(failedTargetIndex);

            JsonNode secondCompleted = awaitJobTerminal(secondJobId, Duration.ofSeconds(20));
            assertThat(secondCompleted.path("state").asText()).isEqualTo(ReindexState.COMPLETED.name());
            assertThat(bootstrapper.resolveCurrentAliasTargets()).containsExactly(targetIndex2);
            assertThat(elasticsearchClient.indices().exists(r -> r.index(targetIndex1)).value()).isTrue();

            // 8. Restart-safe orphan lock recovery test (both pre-switch FAILED and post-switch COMPLETED)
            UUID orphanedBeforeSwitchId = UUID.randomUUID();
            ReindexJobStatus orphanedBeforeSwitch = new ReindexJobStatus(
                    orphanedBeforeSwitchId, null, "crashed-instance-1", ReindexState.RUNNING, "BACKFILLING",
                    targetIndex2, "products_reindex_it_v999", 0, 0, 0, 0, 0, 0, 0, 0, null, Instant.now(), null
            );
            jobStore.saveJob(orphanedBeforeSwitch);
            assertThat(jobStore.tryAcquireLock(orphanedBeforeSwitchId, "crashed-instance-1", targetIndex2, "products_reindex_it_v999")).isTrue();
            jobStore.recoverOrphanedJobOnStartup("restarted-instance-2", bootstrapper.resolveCurrentAliasTargets());
            assertThat(jobStore.findActiveLock()).isEmpty();
            assertThat(jobStore.findJob(orphanedBeforeSwitchId).orElseThrow().state()).isEqualTo(ReindexState.FAILED);
            assertThat(bootstrapper.resolveCurrentAliasTargets()).containsExactly(targetIndex2);

            // Crash AFTER alias already switched to targetIndex2 -> recovers as COMPLETED (RECOVERED_AFTER_ALIAS_SWITCH)
            UUID orphanedAfterSwitchId = UUID.randomUUID();
            ReindexJobStatus orphanedAfterSwitch = new ReindexJobStatus(
                    orphanedAfterSwitchId, null, "crashed-instance-2", ReindexState.RUNNING, "SWITCHING_ALIAS",
                    targetIndex1, targetIndex2, 13, 13, 0, 13, 13, 13, 11, 2, null, Instant.now(), null
            );
            jobStore.saveJob(orphanedAfterSwitch);
            assertThat(jobStore.tryAcquireLock(orphanedAfterSwitchId, "crashed-instance-2", targetIndex1, targetIndex2)).isTrue();
            jobStore.recoverOrphanedJobOnStartup("restarted-instance-3", bootstrapper.resolveCurrentAliasTargets());
            assertThat(jobStore.findActiveLock()).isEmpty();
            ReindexJobStatus recovered = jobStore.findJob(orphanedAfterSwitchId).orElseThrow();
            assertThat(recovered.state()).isEqualTo(ReindexState.COMPLETED);
            assertThat(recovered.phase()).isEqualTo("RECOVERED_AFTER_ALIAS_SWITCH");
        } finally {
            keepSearching.set(false);
            searchLoadFuture.get(5, TimeUnit.SECONDS);
            searchLoadPool.shutdownNow();
        }

        // Verify continuous search ran during the entire migration with ZERO failed requests!
        assertThat(totalSearchRequests.get()).isGreaterThan(10);
        assertThat(failedSearchRequests.get()).isZero();
    }

    private ResponseEntity<String> triggerReindex(String idempotencyKey) {
        HttpHeaders headers = new HttpHeaders();
        headers.set(AdminReindexController.ADMIN_TOKEN_HEADER, ADMIN_TOKEN);
        if (idempotencyKey != null) {
            headers.set("Idempotency-Key", idempotencyKey);
        }
        return restTemplate.exchange("/admin/reindex", HttpMethod.POST, new HttpEntity<>(headers), String.class);
    }

    private JsonNode awaitJobTerminal(UUID jobId, Duration timeout) throws Exception {
        HttpHeaders headers = new HttpHeaders();
        headers.set(AdminReindexController.ADMIN_TOKEN_HEADER, ADMIN_TOKEN);
        long deadline = System.nanoTime() + timeout.toNanos();
        JsonNode latest = null;
        while (System.nanoTime() < deadline) {
            ResponseEntity<String> resp = restTemplate.exchange(
                    "/admin/reindex/" + jobId, HttpMethod.GET, new HttpEntity<>(headers), String.class
            );
            if (resp.getStatusCode() == HttpStatus.OK) {
                latest = objectMapper.readTree(resp.getBody());
                String state = latest.path("state").asText();
                if (ReindexState.COMPLETED.name().equals(state) || ReindexState.FAILED.name().equals(state)) {
                    return latest;
                }
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(150));
        }
        throw new AssertionError("Reindex job did not reach terminal state within " + timeout + "; last=" + latest);
    }

    private void publishKafkaEvent(String eventType, CatalogExportItem item) throws Exception {
        ProductSnapshot snapshot = new ProductSnapshot(
                item.id(), item.sku(), item.name(), item.description(), item.priceCents(),
                item.currency(), item.categoryId(), item.status(), item.version(),
                item.createdAt(), item.updatedAt()
        );
        ProductEventPayload payload = new ProductEventPayload(
                CatalogEventContract.SCHEMA_VERSION_V1, item.id(), item.version(), snapshot
        );
        EventEnvelope<ProductEventPayload> envelope = new EventEnvelope<>(
                UUID.randomUUID(), eventType, CatalogEventContract.SOURCE_CATALOG_SERVICE, Instant.now(), payload
        );
        String json = objectMapper.writeValueAsString(envelope);
        kafkaTemplate.send(new ProducerRecord<>(TEST_TOPIC, item.id().toString(), json)).get(5, TimeUnit.SECONDS);
    }

    private boolean isDocAtVersion(String indexName, UUID id, long expectedEsVersion) {
        try {
            GetResponse<ProductDocument> resp = elasticsearchClient.get(
                    r -> r.index(indexName).id(id.toString()), ProductDocument.class
            );
            return resp.found() && resp.version() == expectedEsVersion;
        } catch (Exception ex) {
            return false;
        }
    }

    private CatalogExportItem exportItem(
            UUID id, String sku, String name, String desc, long priceCents,
            UUID categoryId, String status, long version, Instant ts
    ) {
        return new CatalogExportItem(id, sku, name, desc, priceCents, "USD", categoryId, status, version, ts, ts);
    }

    private void awaitCondition(BooleanSupplier condition, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(100));
        }
        assertThat(condition.getAsBoolean()).as("Condition not met within " + timeout).isTrue();
    }
}
