package com.flashcart.inventory.saga;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.common.event.saga.SagaContract;
import com.flashcart.common.event.saga.SagaMessage;
import com.flashcart.common.event.saga.SagaPayloads.ConfirmInventoryCommand;
import com.flashcart.common.event.saga.SagaPayloads.InventoryConfirmFailedReply;
import com.flashcart.common.event.saga.SagaPayloads.InventoryConfirmedReply;
import com.flashcart.common.event.saga.SagaPayloads.InventoryReleaseFailedReply;
import com.flashcart.common.event.saga.SagaPayloads.InventoryReleasedReply;
import com.flashcart.common.event.saga.SagaPayloads.InventoryReservationFailedReply;
import com.flashcart.common.event.saga.SagaPayloads.InventoryReservedReply;
import com.flashcart.common.event.saga.SagaPayloads.ReleaseInventoryCommand;
import com.flashcart.common.event.saga.SagaPayloads.ReserveInventoryCommand;
import com.flashcart.inventory.api.dto.ReserveItemRequest;
import com.flashcart.inventory.api.dto.ReserveRequest;
import com.flashcart.inventory.api.error.InventoryException;
import com.flashcart.inventory.saga.InventorySagaRepository.ProcessedMessageRow;
import com.flashcart.inventory.service.InventoryService;
import com.flashcart.inventory.service.InventoryService.ReserveOutcome;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.Savepoint;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Service
public class InventorySagaCommandHandler {

    private static final Logger log = LoggerFactory.getLogger(InventorySagaCommandHandler.class);

    private final InventoryService inventoryService;
    private final InventorySagaRepository sagaRepository;
    private final JdbcTemplate jdbcTemplate;
    private final TransactionTemplate transactionTemplate;
    private final ObjectMapper objectMapper;
    private final Clock clock;

    public InventorySagaCommandHandler(
            InventoryService inventoryService,
            InventorySagaRepository sagaRepository,
            JdbcTemplate jdbcTemplate,
            PlatformTransactionManager transactionManager,
            ObjectMapper objectMapper,
            Clock clock
    ) {
        this.inventoryService = inventoryService;
        this.sagaRepository = sagaRepository;
        this.jdbcTemplate = jdbcTemplate;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
        this.objectMapper = objectMapper;
        this.clock = clock;
    }

    public void handleRawCommand(String rawJson) {
        ParsedCommand cmd = parseCommand(rawJson);

        transactionTemplate.executeWithoutResult(tx -> {
            Instant now = Instant.now(clock);
            boolean claimed = sagaRepository.claimMessage(
                    cmd.messageId(), cmd.orderId(), cmd.messageType(), cmd.operationKey(), now
            );

            if (!claimed) {
                ProcessedMessageRow existing = sagaRepository.findProcessedMessage(cmd.messageId())
                        .orElseThrow(() -> new IllegalStateException("Claimed message missing: " + cmd.messageId()));
                if (existing.replyEventId() != null && existing.replyPayload() != null) {
                    // Duplicate delivery: replay exact original completed reply with stable replyEventId in payload.
                    sagaRepository.insertOutboxEvent(
                            UUID.randomUUID(),
                            existing.orderId(),
                            existing.replyEventType(),
                            existing.replyPayload(),
                            now
                    );
                    log.info("Replayed completed reply eventId={} type={} for duplicate command messageId={}",
                            existing.replyEventId(), existing.replyEventType(), cmd.messageId());
                }
                return;
            }

            ReplySpec reply = executeWithSavepoint(cmd, now);
            String replyJson = serialize(reply.envelope());
            sagaRepository.saveCompletedReply(cmd.messageId(), reply.replyEventId(), reply.replyEventType(), replyJson);
            sagaRepository.insertOutboxEvent(reply.replyEventId(), cmd.orderId(), reply.replyEventType(), replyJson, now);
        });
    }

    private ReplySpec executeWithSavepoint(ParsedCommand cmd, Instant now) {
        return jdbcTemplate.execute((ConnectionCallback<ReplySpec>) conn -> {
            Savepoint sp = conn.setSavepoint("inv_saga_cmd");
            try {
                ReplySpec result = switch (cmd.messageType()) {
                    case SagaContract.CMD_RESERVE_INVENTORY -> handleReserve(cmd, now);
                    case SagaContract.CMD_CONFIRM_INVENTORY -> handleConfirm(cmd, now);
                    case SagaContract.CMD_RELEASE_INVENTORY -> handleRelease(cmd, now);
                    default -> throw new IllegalArgumentException("Unsupported inventory command: " + cmd.messageType());
                };
                conn.releaseSavepoint(sp);
                return result;
            } catch (InventoryException ex) {
                conn.rollback(sp);
                conn.releaseSavepoint(sp);
                return mapBusinessFailure(cmd, ex, now);
            }
        });
    }

    private ReplySpec handleReserve(ParsedCommand cmd, Instant now) {
        ReserveInventoryCommand payload = convert(cmd.payloadNode(), ReserveInventoryCommand.class);
        List<ReserveItemRequest> items = payload.items().stream()
                .map(i -> new ReserveItemRequest(i.sku(), i.quantity()))
                .toList();
        ReserveOutcome outcome = inventoryService.reserveInCurrentTransaction(
                new ReserveRequest(cmd.orderId(), items), cmd.operationKey()
        );
        Instant expiresAt = outcome.response().items().getFirst().expiresAt();
        return buildReply(
                cmd,
                SagaContract.EVT_INVENTORY_RESERVED,
                new InventoryReservedReply(cmd.orderId(), expiresAt),
                now
        );
    }

    private ReplySpec handleConfirm(ParsedCommand cmd, Instant now) {
        convert(cmd.payloadNode(), ConfirmInventoryCommand.class);
        inventoryService.confirmInCurrentTransaction(cmd.orderId());
        return buildReply(
                cmd,
                SagaContract.EVT_INVENTORY_CONFIRMED,
                new InventoryConfirmedReply(cmd.orderId()),
                now
        );
    }

    private ReplySpec handleRelease(ParsedCommand cmd, Instant now) {
        convert(cmd.payloadNode(), ReleaseInventoryCommand.class);
        inventoryService.releaseInCurrentTransaction(cmd.orderId());
        return buildReply(
                cmd,
                SagaContract.EVT_INVENTORY_RELEASED,
                new InventoryReleasedReply(cmd.orderId()),
                now
        );
    }

    private ReplySpec mapBusinessFailure(ParsedCommand cmd, InventoryException ex, Instant now) {
        return switch (cmd.messageType()) {
            case SagaContract.CMD_RESERVE_INVENTORY -> buildReply(
                    cmd,
                    SagaContract.EVT_INVENTORY_RESERVATION_FAILED,
                    new InventoryReservationFailedReply(cmd.orderId(), ex.getErrorCode(), ex.getSku(), ex.getMessage()),
                    now
            );
            case SagaContract.CMD_CONFIRM_INVENTORY -> buildReply(
                    cmd,
                    SagaContract.EVT_INVENTORY_CONFIRM_FAILED,
                    new InventoryConfirmFailedReply(cmd.orderId(), ex.getErrorCode(), ex.getMessage()),
                    now
            );
            case SagaContract.CMD_RELEASE_INVENTORY -> {
                // Late/reordered ReleaseInventory when nothing was ever reserved is an idempotent compensation no-op.
                if ("RESERVATION_NOT_FOUND".equals(ex.getErrorCode())) {
                    yield buildReply(
                            cmd,
                            SagaContract.EVT_INVENTORY_RELEASED,
                            new InventoryReleasedReply(cmd.orderId()),
                            now
                    );
                }
                yield buildReply(
                        cmd,
                        SagaContract.EVT_INVENTORY_RELEASE_FAILED,
                        new InventoryReleaseFailedReply(cmd.orderId(), ex.getErrorCode(), ex.getMessage(), false),
                        now
                );
            }
            default -> throw new IllegalArgumentException("Unsupported inventory command: " + cmd.messageType());
        };
    }

    private <T> ReplySpec buildReply(ParsedCommand cmd, String replyType, T payload, Instant now) {
        UUID replyEventId = UUID.randomUUID();
        SagaMessage<T> envelope = new SagaMessage<>(
                replyEventId,
                cmd.orderId(),
                cmd.correlationId(),
                cmd.messageId(),
                cmd.operationKey(),
                replyType,
                SagaContract.SCHEMA_VERSION_V1,
                "inventory-service",
                now,
                payload
        );
        return new ReplySpec(replyEventId, replyType, envelope);
    }

    private ParsedCommand parseCommand(String rawJson) {
        if (rawJson == null || rawJson.isBlank()) {
            throw new IllegalArgumentException("Empty Kafka command payload");
        }
        try {
            JsonNode root = objectMapper.readTree(rawJson);
            UUID messageId = requireUuid(root, "messageId");
            UUID orderId = requireUuid(root, "orderId");
            UUID correlationId = root.hasNonNull("correlationId")
                    ? UUID.fromString(root.path("correlationId").asText())
                    : orderId;
            String messageType = requireText(root, "messageType");
            String operationKey = requireText(root, "operationKey");
            JsonNode payloadNode = root.get("payload");
            if (payloadNode == null || payloadNode.isNull()) {
                throw new IllegalArgumentException("Missing payload field");
            }
            return new ParsedCommand(messageId, orderId, correlationId, messageType, operationKey, payloadNode);
        } catch (IllegalArgumentException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new IllegalArgumentException("Malformed inventory saga command JSON", ex);
        }
    }

    private <T> T convert(JsonNode node, Class<T> type) {
        try {
            return objectMapper.treeToValue(node, type);
        } catch (JsonProcessingException ex) {
            throw new IllegalArgumentException("Invalid payload for " + type.getSimpleName(), ex);
        }
    }

    private String serialize(Object obj) {
        try {
            return objectMapper.writeValueAsString(obj);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize inventory saga reply", ex);
        }
    }

    private static UUID requireUuid(JsonNode node, String field) {
        return UUID.fromString(requireText(node, field));
    }

    private static String requireText(JsonNode node, String field) {
        JsonNode val = node.get(field);
        if (val == null || val.isNull() || val.asText().isBlank()) {
            throw new IllegalArgumentException("Missing required field: " + field);
        }
        return val.asText().trim();
    }

    private record ParsedCommand(
            UUID messageId,
            UUID orderId,
            UUID correlationId,
            String messageType,
            String operationKey,
            JsonNode payloadNode
    ) {
    }

    private record ReplySpec(UUID replyEventId, String replyEventType, SagaMessage<?> envelope) {
    }
}
