package com.flashcart.messaging;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest(classes = MessagingKafkaReliabilityIntegrationTest.TestConfig.class)
@Testcontainers
class MessagingKafkaReliabilityIntegrationTest {

    static final String SOURCE_TOPIC = "starter.test.events.v1";
    static final String DLT_TOPIC = "starter.test.events.v1.DLT";
    static final String LISTENER_ID = "starterReliabilityListener";

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("apache/kafka:3.9.2"));

    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.kafka.consumer.group-id", () -> "starter-reliability-group");
        registry.add("spring.kafka.consumer.auto-offset-reset", () -> "earliest");
        registry.add("spring.kafka.consumer.enable-auto-commit", () -> "false");
        registry.add("spring.kafka.consumer.key-deserializer", () -> "org.apache.kafka.common.serialization.StringDeserializer");
        registry.add("spring.kafka.consumer.value-deserializer", () -> "org.apache.kafka.common.serialization.StringDeserializer");
        registry.add("spring.kafka.producer.key-serializer", () -> "org.apache.kafka.common.serialization.StringSerializer");
        registry.add("spring.kafka.producer.value-serializer", () -> "org.apache.kafka.common.serialization.StringSerializer");
        registry.add("flashcart.messaging.retry.max-retries", () -> "2");
        registry.add("flashcart.messaging.retry.initial-interval-ms", () -> "100");
        registry.add("flashcart.messaging.retry.max-interval-ms", () -> "200");
        registry.add("flashcart.messaging.outage.probe-interval-ms", () -> "5000");
    }

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private TestListener listener;

    @Autowired
    private ConsumerOutageRecoveryCoordinator outageCoordinator;

    @Autowired
    private MeterRegistry meterRegistry;

    @Test
    void verifiesTransientRetriesPoisonDltRoutingOutagePauseResumeAndMetrics() throws Exception {
        // 1. Transient failure recovers on retry #2
        kafkaTemplate.send(SOURCE_TOPIC, "order-retry", "RETRY_ONCE").get();
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(listener.processed).contains("RETRY_ONCE")
        );
        assertThat(meterRegistry.get(MessagingMetrics.METRIC_RETRIES).tag("topic", SOURCE_TOPIC).counter().count())
                .isGreaterThanOrEqualTo(1.0);

        // 2. Poison message routes immediately to DLT preserving key, value & diagnostic headers
        kafkaTemplate.send(SOURCE_TOPIC, "order-poison", "POISON_JSON").get();
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(meterRegistry.get(MessagingMetrics.METRIC_DLT)
                        .tag("topic", SOURCE_TOPIC)
                        .tag("dltTopic", DLT_TOPIC)
                        .counter().count()).isEqualTo(1.0)
        );

        try (KafkaConsumer<String, String> dltConsumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "dlt-verifier-" + System.nanoTime(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class
        ))) {
            dltConsumer.subscribe(List.of(DLT_TOPIC));
            ConsumerRecord<String, String> dltRecord = null;
            long deadline = System.currentTimeMillis() + 10_000L;
            while (dltRecord == null && System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> records = dltConsumer.poll(Duration.ofMillis(250));
                if (!records.isEmpty()) {
                    dltRecord = records.iterator().next();
                }
            }
            assertThat(dltRecord).isNotNull();
            assertThat(dltRecord.key()).isEqualTo("order-poison");
            assertThat(dltRecord.value()).isEqualTo("POISON_JSON");
            assertThat(new String(dltRecord.headers().lastHeader("dlt-original-topic").value(), StandardCharsets.UTF_8))
                    .isEqualTo(SOURCE_TOPIC);
            assertThat(dltRecord.headers().lastHeader("dlt-exception-class")).isNotNull();
        }

        // 3. Prolonged infrastructure outage pauses container without DLT-ing healthy record, then resumes on health probe
        listener.dependencyHealthy.set(false);
        kafkaTemplate.send(SOURCE_TOPIC, "order-outage", "OUTAGE_SENSITIVE").get();
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(outageCoordinator.isPausedForOutage(LISTENER_ID)).isTrue()
        );
        // Healthy record was NOT sent to DLT (still 1)
        assertThat(meterRegistry.get(MessagingMetrics.METRIC_DLT)
                .tag("topic", SOURCE_TOPIC)
                .tag("dltTopic", DLT_TOPIC)
                .counter().count()).isEqualTo(1.0);
        assertThat(meterRegistry.get(MessagingMetrics.METRIC_OUTAGE_PAUSES)
                .tag("listener", LISTENER_ID)
                .counter().count()).isGreaterThanOrEqualTo(1.0);

        // Dependency recovers -> coordinator resumes listener -> uncommitted healthy record is replayed and processed
        listener.dependencyHealthy.set(true);
        outageCoordinator.tryRecoverPausedListeners();

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(outageCoordinator.isPausedForOutage(LISTENER_ID)).isFalse();
            assertThat(listener.processed).contains("OUTAGE_SENSITIVE");
        });

        assertThat(meterRegistry.get(MessagingMetrics.METRIC_RECORDS)
                .tag("topic", SOURCE_TOPIC)
                .tag("outcome", "processed")
                .counter().count()).isGreaterThanOrEqualTo(2.0);
        assertThat(meterRegistry.get(MessagingMetrics.METRIC_LAG)
                .tag("topic", SOURCE_TOPIC)
                .timer().count()).isGreaterThanOrEqualTo(2L);
    }

    @Configuration
    @EnableAutoConfiguration
    static class TestConfig {

        @Bean
        MeterRegistry meterRegistry() {
            return new SimpleMeterRegistry();
        }

        @Bean
        NewTopic sourceTopic() {
            return TopicBuilder.name(SOURCE_TOPIC).partitions(1).replicas(1).build();
        }

        @Bean
        NewTopic dltTopic() {
            return TopicBuilder.name(DLT_TOPIC).partitions(1).replicas(1).build();
        }

        @Bean
        TestListener testListener() {
            return new TestListener();
        }

        @Bean
        ConsumerHealthProbe consumerHealthProbe(TestListener listener) {
            return listener.dependencyHealthy::get;
        }

        @Bean
        ConcurrentKafkaListenerContainerFactory<String, String> testListenerFactory(
                MessagingKafkaFactoryBuilder builder
        ) {
            return builder.forListener(LISTENER_ID)
                    .dltTopic(DLT_TOPIC)
                    .buildContainerFactory();
        }
    }

    static class TestListener {
        final List<String> processed = new CopyOnWriteArrayList<>();
        final AtomicInteger retryCounter = new AtomicInteger();
        final AtomicBoolean dependencyHealthy = new AtomicBoolean(true);

        @KafkaListener(id = LISTENER_ID, topics = SOURCE_TOPIC, containerFactory = "testListenerFactory")
        public void onMessage(ConsumerRecord<String, String> record) {
            String value = record.value();
            if ("RETRY_ONCE".equals(value) && retryCounter.incrementAndGet() == 1) {
                throw new RuntimeException("transient glitch");
            }
            if ("POISON_JSON".equals(value)) {
                throw new NonRetryableMessageException("corrupt payload");
            }
            if ("OUTAGE_SENSITIVE".equals(value) && !dependencyHealthy.get()) {
                throw new RuntimeException("downstream database unavailable");
            }
            processed.add(value);
        }
    }
}
