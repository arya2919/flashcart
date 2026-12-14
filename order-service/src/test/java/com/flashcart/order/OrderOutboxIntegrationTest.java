package com.flashcart.order;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.order.api.controller.OrderController;
import com.flashcart.order.api.dto.CreateOrderItemRequest;
import com.flashcart.order.api.dto.CreateOrderRequest;
import com.flashcart.outbox.OutboxHeaderCustomizer;
import com.flashcart.outbox.OutboxRelayMetrics;
import com.flashcart.outbox.OutboxRelayProcessor;
import com.flashcart.outbox.OutboxRelayProperties;
import com.flashcart.outbox.OutboxStore;
import com.flashcart.outbox.OutboxTopicResolver;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "flashcart.order.saga.enabled=false",
                "flashcart.order.saga.watchdog-enabled=false",
                "flashcart.outbox.relay.enabled=false",
                "flashcart.outbox.relay.batch-size=5",
                "flashcart.outbox.topic.name=order.events.v1",
                "flashcart.outbox.topic.auto-create=true",
                "spring.datasource.hikari.maximum-pool-size=20"
        }
)
@AutoConfigureObservability
@Testcontainers
class OrderOutboxIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16.16-alpine");

    @Container
    @ServiceConnection
    static KafkaContainer kafka = new KafkaContainer("apache/kafka:3.9.2");

    static WireMockServer catalogWireMock;

    @BeforeAll
    static void startWireMock() {
        catalogWireMock = new WireMockServer(WireMockConfiguration.wireMockConfig().dynamicPort());
        catalogWireMock.start();
    }

    @AfterAll
    static void stopWireMock() {
        if (catalogWireMock != null) {
            catalogWireMock.stop();
        }
    }

    @DynamicPropertySource
    static void registerProps(DynamicPropertyRegistry registry) {
        registry.add("flashcart.order.catalog.base-url", () -> catalogWireMock.baseUrl());
    }

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private OutboxRelayProcessor outboxRelayProcessor;

    @Autowired
    private OutboxStore outboxStore;

    @Autowired
    private OutboxRelayProperties outboxProperties;

    @Autowired
    private OutboxTopicResolver topicResolver;

    @Autowired
    private OutboxHeaderCustomizer headerCustomizer;

    @Autowired
    private OutboxRelayMetrics outboxMetrics;

    @Autowired
    private PlatformTransactionManager transactionManager;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private MeterRegistry meterRegistry;

    @Autowired
    private ObjectMapper objectMapper;

    @BeforeEach
    void setUp() {
        catalogWireMock.resetAll();
        jdbcTemplate.execute("DELETE FROM outbox_event");
        jdbcTemplate.execute("DELETE FROM saga_inbox");
        jdbcTemplate.execute("DELETE FROM saga_state");
        jdbcTemplate.execute("DELETE FROM order_idempotency");
        jdbcTemplate.execute("DELETE FROM order_status_history");
        jdbcTemplate.execute("DELETE FROM order_item");
        jdbcTemplate.execute("DELETE FROM orders");
    }

    @Test
    void publishesOrderCreatedEventToKafkaUpdatesMetricsAndExposesPendingGauge() throws Exception {
        UUID productId = UUID.randomUUID();
        stubCatalogProduct(productId, "SKU-OUTBOX-1", "Outbox Item", 3500L, "USD");

        ResponseEntity<String> created = postOrder("user-outbox", "idem-outbox-1", productId, 2, 3500L);
        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        UUID orderId = UUID.fromString(objectMapper.readTree(created.getBody()).path("id").asText());

        UUID expectedEventId = jdbcTemplate.queryForObject(
                "SELECT id FROM outbox_event WHERE aggregate_id = ? AND event_type = 'OrderCreated'", UUID.class, orderId);
        // 2 pending outbox events: OrderCreated -> order.events.v1 and ReserveInventory -> inventory.commands.v1
        assertThat(meterRegistry.get(OutboxRelayMetrics.METRIC_PENDING_EVENTS).gauge().value()).isEqualTo(2.0);

        int published = outboxRelayProcessor.publishNextBatch();
        assertThat(published).isEqualTo(2);
        assertThat(meterRegistry.get(OutboxRelayMetrics.METRIC_PENDING_EVENTS).gauge().value()).isZero();

        List<ConsumerRecord<String, String>> records = consumeRecords("order.events.v1", 1);
        ConsumerRecord<String, String> match = records.stream()
                .filter(r -> orderId.toString().equals(r.key()))
                .findFirst()
                .orElseThrow();

        assertThat(header(match, "eventId")).isEqualTo(expectedEventId.toString());
        assertThat(header(match, "eventType")).isEqualTo("OrderCreated");
        assertThat(header(match, "aggregateId")).isEqualTo(orderId.toString());
        assertThat(header(match, "schemaVersion")).isEqualTo("1");
        assertThat(header(match, "source")).isEqualTo("order-service");

        JsonNode envelope = objectMapper.readTree(match.value());
        assertThat(envelope.path("eventId").asText()).isEqualTo(expectedEventId.toString());
        assertThat(envelope.path("payload").path("totalCents").asLong()).isEqualTo(7000L);

        ResponseEntity<String> prom = restTemplate.getForEntity("/actuator/prometheus", String.class);
        assertThat(prom.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(prom.getBody()).contains("outbox_pending_events");
        assertThat(prom.getBody()).contains("order_outbox_published_total");
    }

    @Test
    void concurrentWorkersClaimDisjointSkipLockedBatchesWithoutDuplicates() throws Exception {
        UUID productId = UUID.randomUUID();
        stubCatalogProduct(productId, "SKU-CONC-OB", "Concurrent Item", 1000L, "USD");

        final int orderCount = 10;
        Set<String> expectedOrderIds = new HashSet<>();
        for (int i = 0; i < orderCount; i++) {
            ResponseEntity<String> resp = postOrder("user-conc-" + i, "idem-conc-" + i, productId, 1, 1000L);
            assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
            expectedOrderIds.add(objectMapper.readTree(resp.getBody()).path("id").asText());
        }

        assertThat(outboxStore.countPending()).isEqualTo(orderCount * 2L);

        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger totalPublished = new AtomicInteger();

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>();
            for (int w = 0; w < 2; w++) {
                futures.add(executor.submit(() -> {
                    ready.countDown();
                    start.await(10, TimeUnit.SECONDS);
                    while (true) {
                        int n = outboxRelayProcessor.publishNextBatch();
                        totalPublished.addAndGet(n);
                        if (n == 0) {
                            break;
                        }
                    }
                    return null;
                }));
            }
            assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
            start.countDown();
            for (Future<?> f : futures) {
                f.get(30, TimeUnit.SECONDS);
            }
        }

        assertThat(totalPublished.get()).isEqualTo(orderCount * 2);
        assertThat(outboxStore.countPending()).isZero();

        List<ConsumerRecord<String, String>> records = consumeRecords("order.events.v1", orderCount);
        Set<String> seenOrderIds = new HashSet<>();
        for (ConsumerRecord<String, String> r : records) {
            if (expectedOrderIds.contains(r.key())) {
                seenOrderIds.add(r.key());
            }
        }
        assertThat(seenOrderIds).containsExactlyInAnyOrderElementsOf(expectedOrderIds);
    }

    @Test
    @SuppressWarnings("unchecked")
    void failureLeavesEventPendingAndRecoveryPublishesSameStableEventId() throws Exception {
        UUID productId = UUID.randomUUID();
        stubCatalogProduct(productId, "SKU-RECOVER", "Recovery Item", 5000L, "USD");

        ResponseEntity<String> resp = postOrder("user-recover", "idem-recover-1", productId, 1, 5000L);
        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        UUID orderId = UUID.fromString(objectMapper.readTree(resp.getBody()).path("id").asText());
        UUID stableEventId = jdbcTemplate.queryForObject(
                "SELECT id FROM outbox_event WHERE aggregate_id = ? AND event_type = 'OrderCreated'", UUID.class, orderId);

        // Simulate Kafka broker failure during first relay attempt
        KafkaTemplate<String, String> failingKafka = mock(KafkaTemplate.class);
        when(failingKafka.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("Simulated broker outage")));
        OutboxRelayProcessor failingProcessor = new OutboxRelayProcessor(
                outboxStore, failingKafka, transactionManager, outboxProperties,
                topicResolver, headerCustomizer, outboxMetrics
        );

        assertThat(failingProcessor.publishNextBatch()).isZero();
        assertThat(outboxStore.countPending()).isEqualTo(2L);

        // Recover with healthy auto-configured processor -> delivers exact same stable eventId
        assertThat(outboxRelayProcessor.publishNextBatch()).isEqualTo(2);
        assertThat(outboxStore.countPending()).isZero();

        List<ConsumerRecord<String, String>> records = consumeRecords("order.events.v1", 1);
        ConsumerRecord<String, String> recovered = records.stream()
                .filter(r -> orderId.toString().equals(r.key()))
                .findFirst()
                .orElseThrow();
        assertThat(header(recovered, "eventId")).isEqualTo(stableEventId.toString());
    }

    private List<ConsumerRecord<String, String>> consumeRecords(String topic, int minCount) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "order-outbox-it-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        List<ConsumerRecord<String, String>> collected = new ArrayList<>();
        long deadline = System.currentTimeMillis() + 15_000L;
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            while (collected.size() < minCount && System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> polled = consumer.poll(Duration.ofMillis(250));
                polled.forEach(collected::add);
            }
        }
        return collected;
    }

    private static String header(ConsumerRecord<String, String> record, String key) {
        return new String(record.headers().lastHeader(key).value(), StandardCharsets.UTF_8);
    }

    private void stubCatalogProduct(UUID id, String sku, String name, long priceCents, String currency) {
        String json = String.format(
                """
                {
                  "id": "%s",
                  "sku": "%s",
                  "name": "%s",
                  "description": "Test",
                  "priceCents": %d,
                  "currency": "%s",
                  "categoryId": "%s",
                  "status": "ACTIVE",
                  "version": 1
                }
                """,
                id, sku, name, priceCents, currency, UUID.randomUUID()
        );
        catalogWireMock.stubFor(get(urlEqualTo("/products/" + id))
                .willReturn(aResponse()
                        .withStatus(200)
                        .withHeader("Content-Type", MediaType.APPLICATION_JSON_VALUE)
                        .withBody(json)));
    }

    private ResponseEntity<String> postOrder(
            String userId, String idemKey, UUID productId, int qty, long expectedPrice
    ) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set(OrderController.USER_ID_HEADER, userId);
        headers.set(OrderController.IDEMPOTENCY_KEY_HEADER, idemKey);
        return restTemplate.exchange(
                "/orders",
                HttpMethod.POST,
                new HttpEntity<>(new CreateOrderRequest("USD", List.of(
                        new CreateOrderItemRequest(productId, qty, expectedPrice)
                )), headers),
                String.class
        );
    }
}
