package com.flashcart.order.dlt;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.common.event.saga.SagaContract;
import com.flashcart.order.api.error.OrderException;
import com.flashcart.order.dlt.DltReplayDtos.DltReplayItemResponse;
import com.flashcart.order.dlt.DltReplayDtos.DltReplayJobResponse;
import com.flashcart.order.dlt.DltReplayDtos.DltReplayRequest;
import com.flashcart.order.saga.OrderSagaKafkaConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Service
public class DltReplayService {

    private static final Logger log = LoggerFactory.getLogger(DltReplayService.class);

    public static final String CATALOG_PRODUCT_TOPIC = "catalog.product.v1";
    public static final String CATALOG_PRODUCT_DLT_TOPIC = "catalog.product.v1.dlt";

    static final Map<String, String> DIRECT_ALLOWLIST = Map.of(
            SagaContract.TOPIC_INVENTORY_COMMANDS_DLT, SagaContract.TOPIC_INVENTORY_COMMANDS_V1,
            SagaContract.TOPIC_PAYMENT_COMMANDS_DLT, SagaContract.TOPIC_PAYMENT_COMMANDS_V1,
            CATALOG_PRODUCT_DLT_TOPIC, CATALOG_PRODUCT_TOPIC
    );

    static final Set<String> SHARED_REPLIES_ALLOWED_TARGETS = Set.of(
            SagaContract.TOPIC_INVENTORY_EVENTS_V1,
            SagaContract.TOPIC_PAYMENT_EVENTS_V1
    );

    private final DltRecordReader recordReader;
    private final DltReplayAuditRepository auditRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final DltReplayProperties properties;
    private final DltReplayMetrics metrics;
    private final ObjectMapper objectMapper;
    private final Clock clock;

    public DltReplayService(
            DltRecordReader recordReader,
            DltReplayAuditRepository auditRepository,
            KafkaTemplate<String, String> kafkaTemplate,
            DltReplayProperties properties,
            DltReplayMetrics metrics,
            ObjectMapper objectMapper,
            Clock clock
    ) {
        this.recordReader = recordReader;
        this.auditRepository = auditRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.properties = properties;
        this.metrics = metrics;
        this.objectMapper = objectMapper;
        this.clock = clock;
    }

    public DltReplayJobResponse replay(DltReplayRequest request, String rawActor) {
        if (request == null || request.dltTopic() == null || request.dltTopic().isBlank()) {
            throw new OrderException(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", "dltTopic is required");
        }
        String dltTopic = request.dltTopic().trim();
        validateAllowlistedDlt(dltTopic);

        if (request.partition() != null && request.partition() < 0) {
            throw new OrderException(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", "partition must be >= 0");
        }
        if (request.fromOffset() != null && request.fromOffset() < 0) {
            throw new OrderException(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", "fromOffset must be >= 0");
        }
        if (request.toOffset() != null && request.toOffset() < 0) {
            throw new OrderException(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", "toOffset must be >= 0");
        }
        if (request.fromOffset() != null && request.toOffset() != null && request.toOffset() < request.fromOffset()) {
            throw new OrderException(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", "toOffset must be >= fromOffset");
        }

        int maxBatch = properties.dltReplay().maxBatchSize();
        int maxRecords = request.maxRecords() != null ? request.maxRecords() : properties.dltReplay().defaultBatchSize();
        if (maxRecords < 1 || maxRecords > maxBatch) {
            throw new OrderException(
                    HttpStatus.BAD_REQUEST,
                    "INVALID_REQUEST",
                    "maxRecords must be between 1 and " + maxBatch
            );
        }

        int maxRate = properties.dltReplay().maxRateLimitPerSecond();
        int rateLimit = request.rateLimitPerSecond() != null
                ? request.rateLimitPerSecond()
                : properties.dltReplay().defaultRateLimitPerSecond();
        if (rateLimit < 1 || rateLimit > maxRate) {
            throw new OrderException(
                    HttpStatus.BAD_REQUEST,
                    "INVALID_REQUEST",
                    "rateLimitPerSecond must be between 1 and " + maxRate
            );
        }

        boolean dryRun = request.dryRun() == null || request.dryRun();
        String actor = normalizeActor(rawActor);
        String reason = normalizeReason(request.reason());

        UUID jobId = UUID.randomUUID();
        Instant startedAt = Instant.now(clock);
        long startNanos = System.nanoTime();

        String initialStatus = dryRun ? "DRY_RUN" : "RUNNING";
        boolean claimed = auditRepository.tryCreateJob(
                jobId,
                dltTopic,
                actor,
                reason,
                dryRun,
                initialStatus,
                request.partition(),
                request.fromOffset(),
                request.toOffset(),
                maxRecords,
                rateLimit,
                startedAt
        );
        if (!claimed) {
            throw new OrderException(
                    HttpStatus.CONFLICT,
                    "REPLAY_ALREADY_RUNNING",
                    "Another replay job is already RUNNING for DLT topic " + dltTopic
            );
        }

        List<DltReplayItemResponse> items = new ArrayList<>();
        int replayedCount = 0;
        int skippedCount = 0;
        int failedCount = 0;
        String finalStatus = dryRun ? "DRY_RUN" : "COMPLETED";
        String errorMessage = null;

        try {
            List<ConsumerRecord<String, String>> records = recordReader.readBounded(
                    dltTopic,
                    request.partition(),
                    request.fromOffset(),
                    request.toOffset(),
                    maxRecords,
                    properties.dltReplay().pollTimeoutMs()
            );

            long minIntervalNanos = TimeUnit.SECONDS.toNanos(1L) / rateLimit;
            long lastSendNanos = 0L;

            for (ConsumerRecord<String, String> source : records) {
                Instant itemTime = Instant.now(clock);
                UUID itemId = UUID.randomUUID();
                String messageId = extractMessageId(source);
                int priorReplayCount = extractReplayCount(source.headers());
                String targetTopic = resolveTargetTopic(dltTopic, source.headers());

                if (targetTopic == null) {
                    skippedCount++;
                    DltReplayItemResponse item = recordItem(
                            itemId, jobId, dltTopic, source, null, messageId, priorReplayCount,
                            "SKIPPED_MALFORMED", "Missing or non-allowlisted original topic header", itemTime
                    );
                    items.add(item);
                    continue;
                }

                if (source.value() == null || source.value().isBlank() || !isValidJson(source.value())) {
                    skippedCount++;
                    DltReplayItemResponse item = recordItem(
                            itemId, jobId, dltTopic, source, targetTopic, messageId, priorReplayCount,
                            "SKIPPED_MALFORMED", "Record payload is blank or invalid JSON", itemTime
                    );
                    items.add(item);
                    continue;
                }

                if (priorReplayCount >= properties.dltReplay().maxReplayCount()) {
                    skippedCount++;
                    DltReplayItemResponse item = recordItem(
                            itemId, jobId, dltTopic, source, targetTopic, messageId, priorReplayCount,
                            "SKIPPED_MAX_REPLAYS", "Exceeded maxReplayCount=" + properties.dltReplay().maxReplayCount(), itemTime
                    );
                    items.add(item);
                    continue;
                }

                if (dryRun) {
                    DltReplayItemResponse item = recordItem(
                            itemId, jobId, dltTopic, source, targetTopic, messageId, priorReplayCount,
                            "PREVIEWED", "Eligible for replay to " + targetTopic, itemTime
                    );
                    items.add(item);
                    continue;
                }

                if (lastSendNanos > 0L) {
                    long waitNanos = minIntervalNanos - (System.nanoTime() - lastSendNanos);
                    if (waitNanos > 0L) {
                        Thread.sleep(waitNanos / 1_000_000L, (int) (waitNanos % 1_000_000L));
                    }
                }

                int nextReplayCount = priorReplayCount + 1;
                ProducerRecord<String, String> replayRecord = buildReplayRecord(
                        source, targetTopic, jobId, dltTopic, actor, nextReplayCount, itemTime
                );

                try {
                    kafkaTemplate.send(replayRecord)
                            .get(properties.dltReplay().sendTimeoutMs(), TimeUnit.MILLISECONDS);
                    lastSendNanos = System.nanoTime();
                    replayedCount++;
                    DltReplayItemResponse item = recordItem(
                            itemId, jobId, dltTopic, source, targetTopic, messageId, nextReplayCount,
                            "PUBLISHED", "Acknowledged by broker on " + targetTopic, itemTime
                    );
                    items.add(item);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    failedCount++;
                    DltReplayItemResponse item = recordItem(
                            itemId, jobId, dltTopic, source, targetTopic, messageId, nextReplayCount,
                            "FAILED", "Interrupted waiting for broker acknowledgement", itemTime
                    );
                    items.add(item);
                    errorMessage = "Replay interrupted waiting for broker acknowledgement";
                    break;
                } catch (Exception ex) {
                    failedCount++;
                    String detail = ex.getMessage() != null ? ex.getMessage() : ex.getClass().getSimpleName();
                    DltReplayItemResponse item = recordItem(
                            itemId, jobId, dltTopic, source, targetTopic, messageId, nextReplayCount,
                            "FAILED", "Broker publish failed: " + detail, itemTime
                    );
                    items.add(item);
                    log.error(
                            "DLT replay publish failed jobId={} dltTopic={} partition={} offset={} targetTopic={}",
                            jobId, dltTopic, source.partition(), source.offset(), targetTopic, ex
                    );
                }
            }

            if (!dryRun) {
                if (failedCount > 0 && replayedCount > 0) {
                    finalStatus = "PARTIAL_FAILURE";
                } else if (failedCount > 0) {
                    finalStatus = "FAILED";
                } else {
                    finalStatus = "COMPLETED";
                }
            }

            Instant completedAt = Instant.now(clock);
            auditRepository.completeJob(
                    jobId, finalStatus, items.size(), replayedCount, skippedCount, failedCount, completedAt, errorMessage
            );
            metrics.recordJob(dltTopic, dryRun, finalStatus.toLowerCase(), System.nanoTime() - startNanos);

            return new DltReplayJobResponse(
                    jobId,
                    dltTopic,
                    actor,
                    reason,
                    dryRun,
                    finalStatus,
                    request.partition(),
                    request.fromOffset(),
                    request.toOffset(),
                    maxRecords,
                    rateLimit,
                    items.size(),
                    replayedCount,
                    skippedCount,
                    failedCount,
                    startedAt,
                    completedAt,
                    errorMessage,
                    items
            );
        } catch (RuntimeException ex) {
            Instant completedAt = Instant.now(clock);
            auditRepository.completeJob(
                    jobId, "FAILED", items.size(), replayedCount, skippedCount, failedCount, completedAt, ex.getMessage()
            );
            metrics.recordJob(dltTopic, dryRun, "failed", System.nanoTime() - startNanos);
            throw ex;
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            Instant completedAt = Instant.now(clock);
            auditRepository.completeJob(
                    jobId, "FAILED", items.size(), replayedCount, skippedCount, failedCount, completedAt, "Interrupted"
            );
            metrics.recordJob(dltTopic, dryRun, "failed", System.nanoTime() - startNanos);
            throw new IllegalStateException("DLT replay interrupted", ex);
        }
    }

    public Optional<DltReplayJobResponse> findJob(UUID jobId) {
        return auditRepository.findJob(jobId);
    }

    public List<DltReplayJobResponse> findRecentJobs(int limit) {
        int safeLimit = Math.min(Math.max(limit, 1), 100);
        return auditRepository.findRecentJobs(safeLimit);
    }

    static ProducerRecord<String, String> buildReplayRecord(
            ConsumerRecord<String, String> source,
            String targetTopic,
            UUID jobId,
            String dltTopic,
            String actor,
            int nextReplayCount,
            Instant replayAt
    ) {
        ProducerRecord<String, String> record = new ProducerRecord<>(targetTopic, source.key(), source.value());
        for (Header header : source.headers()) {
            String key = header.key();
            if (isDiagnosticOrReplayHeader(key)) {
                continue;
            }
            record.headers().add(header);
        }
        addUtf8Header(record, "replay-job-id", jobId.toString());
        addUtf8Header(record, "replay-count", String.valueOf(nextReplayCount));
        addUtf8Header(record, "replay-at", replayAt.toString());
        addUtf8Header(record, "replay-actor", actor);
        addUtf8Header(record, "replay-source-dlt", dltTopic);
        return record;
    }

    private static boolean isDiagnosticOrReplayHeader(String key) {
        if (key == null) {
            return true;
        }
        return key.startsWith("dlt-")
                || key.startsWith("kafka_dlt-")
                || key.startsWith("replay-");
    }

    private void validateAllowlistedDlt(String dltTopic) {
        if (!DIRECT_ALLOWLIST.containsKey(dltTopic)
                && !OrderSagaKafkaConfig.TOPIC_ORDER_SAGA_REPLIES_DLT.equals(dltTopic)) {
            throw new OrderException(
                    HttpStatus.BAD_REQUEST,
                    "TOPIC_NOT_ALLOWLISTED",
                    "DLT topic is not allowlisted for replay: " + dltTopic
            );
        }
    }

    private String resolveTargetTopic(String dltTopic, Headers headers) {
        String direct = DIRECT_ALLOWLIST.get(dltTopic);
        if (direct != null) {
            return direct;
        }
        String original = extractHeader(headers, "dlt-original-topic");
        if (original == null) {
            original = extractHeader(headers, "kafka_dlt-original-topic");
        }
        if (original != null && SHARED_REPLIES_ALLOWED_TARGETS.contains(original)) {
            return original;
        }
        return null;
    }

    private String extractMessageId(ConsumerRecord<String, String> source) {
        String fromHeader = extractHeader(source.headers(), "eventId");
        if (fromHeader == null) {
            fromHeader = extractHeader(source.headers(), "messageId");
        }
        if (fromHeader != null && !fromHeader.isBlank()) {
            return fromHeader;
        }
        if (source.value() != null && !source.value().isBlank()) {
            try {
                JsonNode root = objectMapper.readTree(source.value());
                if (root.hasNonNull("messageId")) {
                    return root.get("messageId").asText();
                }
                if (root.hasNonNull("eventId")) {
                    return root.get("eventId").asText();
                }
            } catch (Exception ignored) {
                // Handled by malformed JSON check
            }
        }
        return null;
    }

    private boolean isValidJson(String payload) {
        try {
            JsonNode node = objectMapper.readTree(payload);
            return node != null && node.isObject();
        } catch (Exception ex) {
            return false;
        }
    }

    private static int extractReplayCount(Headers headers) {
        String raw = extractHeader(headers, "replay-count");
        if (raw == null || raw.isBlank()) {
            return 0;
        }
        try {
            return Math.max(0, Integer.parseInt(raw.trim()));
        } catch (NumberFormatException ex) {
            return 0;
        }
    }

    private static String extractHeader(Headers headers, String name) {
        Header h = headers.lastHeader(name);
        if (h == null || h.value() == null) {
            return null;
        }
        return new String(h.value(), StandardCharsets.UTF_8);
    }

    private DltReplayItemResponse recordItem(
            UUID itemId,
            UUID jobId,
            String dltTopic,
            ConsumerRecord<String, String> source,
            String targetTopic,
            String messageId,
            int replayCount,
            String outcome,
            String detail,
            Instant processedAt
    ) {
        auditRepository.insertItem(
                itemId,
                jobId,
                dltTopic,
                source.partition(),
                source.offset(),
                targetTopic,
                source.key(),
                messageId,
                replayCount,
                outcome,
                detail,
                processedAt
        );
        metrics.recordItem(dltTopic, outcome.toLowerCase());
        return new DltReplayItemResponse(
                itemId,
                dltTopic,
                source.partition(),
                source.offset(),
                targetTopic,
                source.key(),
                messageId,
                replayCount,
                outcome,
                detail,
                processedAt
        );
    }

    private static void addUtf8Header(ProducerRecord<String, String> record, String key, String value) {
        record.headers().add(new RecordHeader(key, value.getBytes(StandardCharsets.UTF_8)));
    }

    private static String normalizeActor(String rawActor) {
        if (rawActor == null || rawActor.isBlank()) {
            return "admin";
        }
        String trimmed = rawActor.trim();
        return trimmed.length() > 100 ? trimmed.substring(0, 100) : trimmed;
    }

    private static String normalizeReason(String rawReason) {
        if (rawReason == null || rawReason.isBlank()) {
            return null;
        }
        String trimmed = rawReason.trim();
        return trimmed.length() > 500 ? trimmed.substring(0, 500) : trimmed;
    }
}
