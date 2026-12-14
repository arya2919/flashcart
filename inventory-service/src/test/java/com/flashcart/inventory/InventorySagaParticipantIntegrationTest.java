package com.flashcart.inventory;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.common.event.saga.SagaContract;
import com.flashcart.common.event.saga.SagaMessage;
import com.flashcart.common.event.saga.SagaPayloads.ConfirmInventoryCommand;
import com.flashcart.common.event.saga.SagaPayloads.ReleaseInventoryCommand;
import com.flashcart.common.event.saga.SagaPayloads.ReserveInventoryCommand;
import com.flashcart.common.event.saga.SagaPayloads.ReserveInventoryItem;
import com.flashcart.inventory.saga.InventorySagaCommandHandler;
import com.flashcart.inventory.service.InventoryService;
import com.flashcart.inventory.service.ReservationExpiryService;
import com.flashcart.outbox.OutboxRelayProcessor;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {
                "flashcart.inventory.saga.enabled=true",
                "flashcart.inventory.expiry.enabled=false",
                "flashcart.outbox.relay.enabled=false",
                "flashcart.outbox.topic.auto-create=true",
                "spring.datasource.hikari.maximum-pool-size=20"
        }
)
@Testcontainers
class InventorySagaParticipantIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16.16-alpine");

    @Container
    @ServiceConnection
    static KafkaContainer kafka = new KafkaContainer("apache/kafka:3.9.2");

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private InventoryService inventoryService;

    @Autowired
    private InventorySagaCommandHandler commandHandler;

    @Autowired
    private ReservationExpiryService expiryService;

    @Autowired
    private OutboxRelayProcessor outboxRelayProcessor;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    @BeforeEach
    void setUp() {
        jdbcTemplate.execute("DELETE FROM outbox_event");
        jdbcTemplate.execute("DELETE FROM processed_message");
        jdbcTemplate.execute("DELETE FROM reservation");
        jdbcTemplate.execute("DELETE FROM reservation_order");
        jdbcTemplate.execute("DELETE FROM stock_item");
    }

    @Test
    void processesReserveAndConfirmCommandsViaKafkaAndPublishesCorrelatedReplies() throws Exception {
        inventoryService.upsertStock("SAGA-SKU-1", 10);
        UUID orderId = UUID.randomUUID();
        UUID corrId = UUID.randomUUID();
        UUID reserveMsgId = UUID.randomUUID();

        SagaMessage<ReserveInventoryCommand> reserveCmd = new SagaMessage<>(
                reserveMsgId, orderId, corrId, null, "reserve:" + orderId,
                SagaContract.CMD_RESERVE_INVENTORY, SagaContract.SCHEMA_VERSION_V1,
                "order-service", Instant.now(),
                new ReserveInventoryCommand(orderId, List.of(new ReserveInventoryItem("SAGA-SKU-1", 3)))
        );
        kafkaTemplate.send(SagaContract.TOPIC_INVENTORY_COMMANDS_V1, orderId.toString(),
                objectMapper.writeValueAsString(reserveCmd)).get(10, TimeUnit.SECONDS);

        waitForProcessedMessage(reserveMsgId);
        assertThat(inventoryService.getStock("SAGA-SKU-1").reserved()).isEqualTo(3);

        assertThat(outboxRelayProcessor.publishNextBatch()).isEqualTo(1);
        ConsumerRecord<String, String> reservedRecord = consumeForOrder(SagaContract.TOPIC_INVENTORY_EVENTS_V1, orderId,
                SagaContract.EVT_INVENTORY_RESERVED);
        JsonNode reservedJson = objectMapper.readTree(reservedRecord.value());
        assertThat(reservedJson.path("correlationId").asText()).isEqualTo(corrId.toString());
        assertThat(reservedJson.path("causationId").asText()).isEqualTo(reserveMsgId.toString());

        // ConfirmInventory
        UUID confirmMsgId = UUID.randomUUID();
        SagaMessage<ConfirmInventoryCommand> confirmCmd = new SagaMessage<>(
                confirmMsgId, orderId, corrId, reserveMsgId, "confirm:" + orderId,
                SagaContract.CMD_CONFIRM_INVENTORY, SagaContract.SCHEMA_VERSION_V1,
                "order-service", Instant.now(),
                new ConfirmInventoryCommand(orderId)
        );
        kafkaTemplate.send(SagaContract.TOPIC_INVENTORY_COMMANDS_V1, orderId.toString(),
                objectMapper.writeValueAsString(confirmCmd)).get(10, TimeUnit.SECONDS);

        waitForProcessedMessage(confirmMsgId);
        assertThat(inventoryService.getStock("SAGA-SKU-1").onHand()).isEqualTo(7);
        assertThat(inventoryService.getStock("SAGA-SKU-1").reserved()).isZero();

        assertThat(outboxRelayProcessor.publishNextBatch()).isEqualTo(1);
        ConsumerRecord<String, String> confirmedRecord = consumeForOrder(SagaContract.TOPIC_INVENTORY_EVENTS_V1, orderId,
                SagaContract.EVT_INVENTORY_CONFIRMED);
        assertThat(objectMapper.readTree(confirmedRecord.value()).path("causationId").asText())
                .isEqualTo(confirmMsgId.toString());
    }

    @Test
    void rollsBackPartialMultiSkuReservationAtomicallyAndHandlesDuplicatesCompensationsAndExpiry() throws Exception {
        inventoryService.upsertStock("MULTI-A", 10);
        inventoryService.upsertStock("MULTI-B", 1);

        // 1. Multi-SKU OUT_OF_STOCK: SKU-A must roll back via Savepoint while inbox + failure reply commit atomically!
        UUID failOrderId = UUID.randomUUID();
        UUID failMsgId = UUID.randomUUID();
        String failCmdJson = objectMapper.writeValueAsString(new SagaMessage<>(
                failMsgId, failOrderId, failOrderId, null, "reserve:" + failOrderId,
                SagaContract.CMD_RESERVE_INVENTORY, SagaContract.SCHEMA_VERSION_V1,
                "order-service", Instant.now(),
                new ReserveInventoryCommand(failOrderId, List.of(
                        new ReserveInventoryItem("MULTI-A", 4),
                        new ReserveInventoryItem("MULTI-B", 5)
                ))
        ));
        commandHandler.handleRawCommand(failCmdJson);

        assertThat(inventoryService.getStock("MULTI-A").reserved()).isZero();
        assertThat(inventoryService.getStock("MULTI-B").reserved()).isZero();
        String failReplyType = jdbcTemplate.queryForObject(
                "SELECT reply_event_type FROM processed_message WHERE message_id = ?", String.class, failMsgId);
        assertThat(failReplyType).isEqualTo(SagaContract.EVT_INVENTORY_RESERVATION_FAILED);

        // 2. Concurrent duplicate delivery (10 virtual threads, same messageId) -> 1 reservation, stable replyEventId!
        UUID dupOrderId = UUID.randomUUID();
        UUID dupMsgId = UUID.randomUUID();
        String dupCmdJson = objectMapper.writeValueAsString(new SagaMessage<>(
                dupMsgId, dupOrderId, dupOrderId, null, "reserve:" + dupOrderId,
                SagaContract.CMD_RESERVE_INVENTORY, SagaContract.SCHEMA_VERSION_V1,
                "order-service", Instant.now(),
                new ReserveInventoryCommand(dupOrderId, List.of(new ReserveInventoryItem("MULTI-A", 2)))
        ));

        CountDownLatch ready = new CountDownLatch(10);
        CountDownLatch start = new CountDownLatch(1);
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                futures.add(executor.submit(() -> {
                    ready.countDown();
                    start.await(10, TimeUnit.SECONDS);
                    commandHandler.handleRawCommand(dupCmdJson);
                    return null;
                }));
            }
            assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
            start.countDown();
            for (Future<?> f : futures) {
                f.get(20, TimeUnit.SECONDS);
            }
        }

        // Stock reserved ONCE (2 units), all outbox replies carry the exact same stable replyEventId!
        assertThat(inventoryService.getStock("MULTI-A").reserved()).isEqualTo(2);
        UUID stableReplyId = jdbcTemplate.queryForObject(
                "SELECT reply_event_id FROM processed_message WHERE message_id = ?", UUID.class, dupMsgId);
        List<String> outboxPayloads = jdbcTemplate.queryForList(
                "SELECT payload::text FROM outbox_event WHERE aggregate_id = ? AND event_type = ?",
                String.class, dupOrderId, SagaContract.EVT_INVENTORY_RESERVED
        );
        assertThat(outboxPayloads).hasSize(10);
        for (String payload : outboxPayloads) {
            assertThat(objectMapper.readTree(payload).path("messageId").asText()).isEqualTo(stableReplyId.toString());
        }

        // 3. Late/reordered ReleaseInventory on never-reserved order -> idempotent InventoryReleased
        UUID unknownOrderId = UUID.randomUUID();
        UUID lateRelMsgId = UUID.randomUUID();
        commandHandler.handleRawCommand(objectMapper.writeValueAsString(new SagaMessage<>(
                lateRelMsgId, unknownOrderId, unknownOrderId, null, "release:" + unknownOrderId,
                SagaContract.CMD_RELEASE_INVENTORY, SagaContract.SCHEMA_VERSION_V1,
                "order-service", Instant.now(),
                new ReleaseInventoryCommand(unknownOrderId, "Compensation for never-reserved order")
        )));
        assertThat(jdbcTemplate.queryForObject(
                "SELECT reply_event_type FROM processed_message WHERE message_id = ?", String.class, lateRelMsgId))
                .isEqualTo(SagaContract.EVT_INVENTORY_RELEASED);

        // 4. Expiry emits InventoryReservationExpired outbox event
        jdbcTemplate.update(
                "UPDATE reservation SET expires_at = ? WHERE order_id = ?",
                Timestamp.from(Instant.now().minusSeconds(60)), dupOrderId
        );
        expiryService.expireDueReservations();
        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_event WHERE aggregate_id = ? AND event_type = ?",
                Integer.class, dupOrderId, SagaContract.EVT_INVENTORY_RESERVATION_EXPIRED))
                .isEqualTo(1);
    }

    @Test
    void routesPoisonCommandToDltWithoutBlockingConsumer() throws Exception {
        kafkaTemplate.send(SagaContract.TOPIC_INVENTORY_COMMANDS_V1, "poison-key", "{not-valid-json")
                .get(10, TimeUnit.SECONDS);

        List<ConsumerRecord<String, String>> dltRecords = consumeAny(SagaContract.TOPIC_INVENTORY_COMMANDS_DLT, 1);
        assertThat(dltRecords).isNotEmpty();
        assertThat(dltRecords.getFirst().value()).isEqualTo("{not-valid-json");
    }

    private void waitForProcessedMessage(UUID messageId) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 15_000L;
        while (System.currentTimeMillis() < deadline) {
            Integer count = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM processed_message WHERE message_id = ?", Integer.class, messageId);
            if (count != null && count == 1) {
                return;
            }
            Thread.sleep(100L);
        }
        throw new AssertionError("Timed out waiting for processed_message: " + messageId);
    }

    private ConsumerRecord<String, String> consumeForOrder(String topic, UUID orderId, String expectedType) throws Exception {
        long deadline = System.currentTimeMillis() + 15_000L;
        try (KafkaConsumer<String, String> consumer = createConsumer()) {
            consumer.subscribe(List.of(topic));
            while (System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> polled = consumer.poll(Duration.ofMillis(250));
                for (ConsumerRecord<String, String> r : polled) {
                    if (orderId.toString().equals(r.key())) {
                        JsonNode json = objectMapper.readTree(r.value());
                        if (expectedType.equals(json.path("messageType").asText())) {
                            return r;
                        }
                    }
                }
            }
        }
        throw new AssertionError("Timed out waiting for " + expectedType + " for order " + orderId);
    }

    private List<ConsumerRecord<String, String>> consumeAny(String topic, int minCount) {
        List<ConsumerRecord<String, String>> collected = new ArrayList<>();
        long deadline = System.currentTimeMillis() + 15_000L;
        try (KafkaConsumer<String, String> consumer = createConsumer()) {
            consumer.subscribe(List.of(topic));
            while (collected.size() < minCount && System.currentTimeMillis() < deadline) {
                consumer.poll(Duration.ofMillis(250)).forEach(collected::add);
            }
        }
        return collected;
    }

    private KafkaConsumer<String, String> createConsumer() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "inv-saga-it-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        return new KafkaConsumer<>(props);
    }
}
