package com.flashcart.order.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.common.event.EventEnvelope;
import com.flashcart.order.api.dto.CreateOrderItemRequest;
import com.flashcart.order.api.dto.CreateOrderRequest;
import com.flashcart.order.api.dto.OrderItemResponse;
import com.flashcart.order.api.dto.OrderResponse;
import com.flashcart.order.api.dto.OrderStatusHistoryResponse;
import com.flashcart.order.api.dto.OrderSummaryResponse;
import com.flashcart.order.api.dto.PagedResponse;
import com.flashcart.order.api.error.OrderException;
import com.flashcart.order.client.CatalogClient;
import com.flashcart.order.client.CatalogProductDto;
import com.flashcart.order.config.OrderProperties;
import com.flashcart.order.domain.Order;
import com.flashcart.order.domain.Order.OrderLine;
import com.flashcart.order.domain.Order.StatusTransition;
import com.flashcart.order.event.OrderCreatedEventPayload;
import com.flashcart.order.event.OrderCreatedEventPayload.OrderCreatedItemPayload;
import com.flashcart.order.metrics.OrderMetrics;
import com.flashcart.order.repository.OrderJdbcRepository;
import com.flashcart.order.repository.OrderJdbcRepository.IdempotencyRecord;
import com.flashcart.order.repository.OrderJdbcRepository.OrderSummaryRow;
import com.flashcart.order.saga.SagaOrchestrator;
import com.flashcart.order.sse.OrderSsePublisher;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

@Service
public class OrderService {

    private static final int MAX_USER_ID_LENGTH = 64;
    private static final int MAX_IDEMPOTENCY_KEY_LENGTH = 128;
    private static final int MAX_ITEMS_PER_ORDER = 50;
    private static final int MAX_QUANTITY_PER_ITEM = 99;
    private static final int MAX_PAGE_SIZE = 100;

    private final OrderJdbcRepository repository;
    private final CatalogClient catalogClient;
    private final SagaOrchestrator sagaOrchestrator;
    private final TransactionTemplate transactionTemplate;
    private final ObjectMapper objectMapper;
    private final OrderProperties properties;
    private final OrderMetrics metrics;
    private final OrderSsePublisher ssePublisher;
    private final Clock clock;

    public OrderService(
            OrderJdbcRepository repository,
            CatalogClient catalogClient,
            SagaOrchestrator sagaOrchestrator,
            PlatformTransactionManager transactionManager,
            ObjectMapper objectMapper,
            OrderProperties properties,
            OrderMetrics metrics,
            OrderSsePublisher ssePublisher,
            Clock clock
    ) {
        this.repository = repository;
        this.catalogClient = catalogClient;
        this.sagaOrchestrator = sagaOrchestrator;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
        this.objectMapper = objectMapper;
        this.properties = properties;
        this.metrics = metrics;
        this.ssePublisher = ssePublisher;
        this.clock = clock;
    }

    public CreateOrderOutcome createOrder(String rawUserId, String rawIdempotencyKey, CreateOrderRequest request) {
        long startNanos = System.nanoTime();
        String outcome = "error";
        try {
            String userId = validateUserId(rawUserId);
            String idempotencyKey = validateIdempotencyKey(rawIdempotencyKey);
            if (request == null) {
                outcome = "validation_error";
                throw new OrderException(HttpStatus.BAD_REQUEST, "INVALID_PARAMETER", "Request body is required");
            }

            String expectedCurrency = normalizeOptionalCurrency(request.expectedCurrency());
            List<CanonicalRequestItem> canonicalItems = canonicalizeItems(request.items());
            String fingerprint = computeFingerprint(userId, expectedCurrency, canonicalItems);

            // Fast-path idempotency replay BEFORE calling external Catalog Service.
            Optional<IdempotencyRecord> existing = repository.findIdempotency(userId, idempotencyKey);
            if (existing.isPresent()) {
                IdempotencyRecord rec = existing.get();
                if (!rec.requestFingerprint().equals(fingerprint)) {
                    outcome = "conflict";
                    throw new OrderException(
                            HttpStatus.CONFLICT,
                            "IDEMPOTENCY_CONFLICT",
                            "Idempotency-Key was already used with a different order payload"
                    );
                }
                if (rec.orderId() != null) {
                    Order existingOrder = repository.findOrderByIdAndUser(rec.orderId(), userId)
                            .orElseThrow(() -> new IllegalStateException(
                                    "Linked order missing for idempotency record: orderId=" + rec.orderId()
                            ));
                    outcome = "replayed";
                    return new CreateOrderOutcome(toOrderResponse(existingOrder), true);
                }
            }

            // Direct Catalog Service validation OUTSIDE any PostgreSQL transaction.
            ValidatedCatalogOrder validated = validateAgainstCatalog(expectedCurrency, canonicalItems);

            Instant now = Instant.now(clock);
            Instant expiresAt = now.plus(properties.idempotencyTtlHours(), ChronoUnit.HOURS);
            UUID orderId = UUID.randomUUID();
            Order pendingOrder;
            try {
                pendingOrder = Order.createPending(orderId, userId, validated.currency(), validated.lines(), now);
            } catch (ArithmeticException ex) {
                outcome = "validation_error";
                throw new OrderException(
                        HttpStatus.UNPROCESSABLE_ENTITY,
                        "MONETARY_OVERFLOW",
                        "Order total exceeds maximum supported minor-unit integer range"
                );
            }

            UUID eventId = UUID.randomUUID();
            String outboxPayloadJson = serializeOrderCreatedEvent(eventId, pendingOrder, now);

            // Single PostgreSQL ACID transaction persists idempotency claim, order, items, history, and outbox atomically.
            CreateOrderOutcome txResult = transactionTemplate.execute(tx -> {
                boolean claimed = repository.claimIdempotency(userId, idempotencyKey, fingerprint, now, expiresAt);
                if (!claimed) {
                    IdempotencyRecord winner = repository.findIdempotency(userId, idempotencyKey)
                            .orElseThrow(() -> new IllegalStateException("Idempotency conflict without winning record"));
                    if (!winner.requestFingerprint().equals(fingerprint)) {
                        throw new OrderException(
                                HttpStatus.CONFLICT,
                                "IDEMPOTENCY_CONFLICT",
                                "Idempotency-Key was already used with a different order payload"
                        );
                    }
                    if (winner.orderId() == null) {
                        throw new IllegalStateException("Winning idempotency record has null orderId");
                    }
                    Order winnerOrder = repository.findOrderByIdAndUser(winner.orderId(), userId)
                            .orElseThrow(() -> new IllegalStateException(
                                    "Winning order missing for orderId=" + winner.orderId()
                            ));
                    return new CreateOrderOutcome(toOrderResponse(winnerOrder), true);
                }

                repository.insertOrder(pendingOrder);
                repository.insertOrderItems(pendingOrder.id(), pendingOrder.items());
                long initialSeq = repository.insertStatusHistory(pendingOrder.history().getFirst());
                ssePublisher.publishAfterCommit(
                        pendingOrder.id(),
                        initialSeq,
                        pendingOrder.status(),
                        null,
                        pendingOrder.createdAt()
                );
                repository.insertOutboxEvent(
                        eventId,
                        "Order",
                        pendingOrder.id(),
                        "OrderCreated",
                        outboxPayloadJson,
                        now
                );
                sagaOrchestrator.initiateSagaInCurrentTransaction(pendingOrder, now);
                repository.linkIdempotencyOrder(userId, idempotencyKey, pendingOrder.id());
                return new CreateOrderOutcome(toOrderResponse(pendingOrder), false);
            });

            if (txResult == null) {
                throw new IllegalStateException("Order creation transaction returned null");
            }
            outcome = txResult.replayed() ? "replayed" : "success";
            return txResult;
        } catch (OrderException ex) {
            if ("error".equals(outcome)) {
                outcome = classifyErrorOutcome(ex);
            }
            throw ex;
        } finally {
            metrics.recordOperation("create", outcome, System.nanoTime() - startNanos);
        }
    }

    @Transactional(readOnly = true)
    public OrderResponse getOrder(String rawUserId, UUID orderId) {
        long startNanos = System.nanoTime();
        String outcome = "error";
        try {
            String userId = validateUserId(rawUserId);
            if (orderId == null) {
                outcome = "validation_error";
                throw new OrderException(HttpStatus.BAD_REQUEST, "INVALID_PARAMETER", "orderId is required");
            }
            Order order = repository.findOrderByIdAndUser(orderId, userId)
                    .orElseThrow(() -> new OrderException(
                            HttpStatus.NOT_FOUND,
                            "ORDER_NOT_FOUND",
                            "Order not found: " + orderId
                    ));
            outcome = "success";
            return toOrderResponse(order);
        } catch (OrderException ex) {
            if ("error".equals(outcome)) {
                outcome = classifyErrorOutcome(ex);
            }
            throw ex;
        } finally {
            metrics.recordOperation("get", outcome, System.nanoTime() - startNanos);
        }
    }

    @Transactional(readOnly = true)
    public PagedResponse<OrderSummaryResponse> listOrders(String rawUserId, int page, int size) {
        long startNanos = System.nanoTime();
        String outcome = "error";
        try {
            String userId = validateUserId(rawUserId);
            if (page < 0) {
                outcome = "validation_error";
                throw new OrderException(HttpStatus.BAD_REQUEST, "INVALID_PARAMETER", "page must be >= 0");
            }
            if (size < 1 || size > MAX_PAGE_SIZE) {
                outcome = "validation_error";
                throw new OrderException(
                        HttpStatus.BAD_REQUEST,
                        "INVALID_PARAMETER",
                        "size must be between 1 and " + MAX_PAGE_SIZE
                );
            }
            long offsetLong = (long) page * size;
            if (offsetLong > Integer.MAX_VALUE) {
                outcome = "validation_error";
                throw new OrderException(HttpStatus.BAD_REQUEST, "INVALID_PARAMETER", "Pagination depth exceeded");
            }

            long total = repository.countOrdersByUser(userId);
            List<OrderSummaryRow> rows = total == 0
                    ? List.of()
                    : repository.findOrdersByUser(userId, size, (int) offsetLong);
            List<OrderSummaryResponse> summaries = rows.stream()
                    .map(r -> new OrderSummaryResponse(
                            r.id(), r.userId(), r.status(), r.totalCents(), r.currency(),
                            r.version(), r.itemCount(), r.createdAt(), r.updatedAt()
                    ))
                    .toList();
            outcome = "success";
            return PagedResponse.of(summaries, page, size, total);
        } catch (OrderException ex) {
            if ("error".equals(outcome)) {
                outcome = classifyErrorOutcome(ex);
            }
            throw ex;
        } finally {
            metrics.recordOperation("list", outcome, System.nanoTime() - startNanos);
        }
    }

    private ValidatedCatalogOrder validateAgainstCatalog(
            String expectedCurrency,
            List<CanonicalRequestItem> canonicalItems
    ) {
        String orderCurrency = null;
        List<OrderLine> lines = new ArrayList<>(canonicalItems.size());

        for (CanonicalRequestItem item : canonicalItems) {
            CatalogProductDto product = catalogClient.fetchProduct(item.productId());
            if (!product.isActive()) {
                throw new OrderException(
                        HttpStatus.UNPROCESSABLE_ENTITY,
                        "PRODUCT_INACTIVE",
                        "Product is not active and cannot be ordered: " + item.productId(),
                        Map.of("productId", item.productId().toString())
                );
            }
            if (product.priceCents() < 0) {
                throw new OrderException(
                        HttpStatus.SERVICE_UNAVAILABLE,
                        "CATALOG_UNAVAILABLE",
                        "Catalog returned negative price for product: " + item.productId(),
                        Map.of("productId", item.productId().toString())
                );
            }

            String productCurrency = product.currency().trim().toUpperCase(Locale.ROOT);
            if (!productCurrency.matches("^[A-Z]{3}$")) {
                throw new OrderException(
                        HttpStatus.SERVICE_UNAVAILABLE,
                        "CATALOG_UNAVAILABLE",
                        "Catalog returned invalid currency for product: " + item.productId(),
                        Map.of("productId", item.productId().toString())
                );
            }

            if (expectedCurrency != null && !expectedCurrency.equals(productCurrency)) {
                throw new OrderException(
                        HttpStatus.CONFLICT,
                        "CURRENCY_MISMATCH",
                        "Product currency changed since client request for product: " + item.productId(),
                        Map.of(
                                "productId", item.productId().toString(),
                                "expectedCurrency", expectedCurrency,
                                "currentCurrency", productCurrency
                        )
                );
            }

            if (orderCurrency == null) {
                orderCurrency = productCurrency;
            } else if (!orderCurrency.equals(productCurrency)) {
                throw new OrderException(
                        HttpStatus.UNPROCESSABLE_ENTITY,
                        "MIXED_CURRENCY_ORDER",
                        "All items in an order must share a single currency",
                        Map.of(
                                "orderCurrency", orderCurrency,
                                "conflictingCurrency", productCurrency,
                                "productId", item.productId().toString()
                        )
                );
            }

            if (item.expectedUnitPriceCents() != null && item.expectedUnitPriceCents() != product.priceCents()) {
                throw new OrderException(
                        HttpStatus.CONFLICT,
                        "PRICE_MISMATCH",
                        "Product price changed since client request for product: " + item.productId(),
                        Map.of(
                                "productId", item.productId().toString(),
                                "expectedUnitPriceCents", item.expectedUnitPriceCents(),
                                "currentUnitPriceCents", product.priceCents()
                        )
                );
            }

            try {
                lines.add(OrderLine.create(
                        product.id(),
                        product.sku().trim(),
                        product.name().trim(),
                        product.priceCents(),
                        item.quantity()
                ));
            } catch (ArithmeticException ex) {
                throw new OrderException(
                        HttpStatus.UNPROCESSABLE_ENTITY,
                        "MONETARY_OVERFLOW",
                        "Line total exceeds maximum supported minor-unit integer range",
                        Map.of("productId", item.productId().toString())
                );
            }
        }

        return new ValidatedCatalogOrder(orderCurrency, lines);
    }

    List<CanonicalRequestItem> canonicalizeItems(List<CreateOrderItemRequest> items) {
        if (items == null || items.isEmpty()) {
            throw new OrderException(HttpStatus.BAD_REQUEST, "INVALID_PARAMETER", "items must not be empty");
        }
        if (items.size() > MAX_ITEMS_PER_ORDER) {
            throw new OrderException(
                    HttpStatus.BAD_REQUEST,
                    "INVALID_PARAMETER",
                    "Order cannot exceed " + MAX_ITEMS_PER_ORDER + " distinct items"
            );
        }

        Set<UUID> seen = new HashSet<>(items.size());
        List<CanonicalRequestItem> canonical = new ArrayList<>(items.size());
        for (CreateOrderItemRequest item : items) {
            if (item == null || item.productId() == null) {
                throw new OrderException(HttpStatus.BAD_REQUEST, "INVALID_PARAMETER", "Each item must specify productId");
            }
            if (item.quantity() == null || item.quantity() < 1 || item.quantity() > MAX_QUANTITY_PER_ITEM) {
                throw new OrderException(
                        HttpStatus.BAD_REQUEST,
                        "INVALID_PARAMETER",
                        "Each item quantity must be between 1 and " + MAX_QUANTITY_PER_ITEM
                );
            }
            if (item.expectedUnitPriceCents() != null && item.expectedUnitPriceCents() < 0) {
                throw new OrderException(
                        HttpStatus.BAD_REQUEST,
                        "INVALID_PARAMETER",
                        "expectedUnitPriceCents must be >= 0"
                );
            }
            if (!seen.add(item.productId())) {
                throw new OrderException(
                        HttpStatus.BAD_REQUEST,
                        "DUPLICATE_PRODUCT",
                        "Duplicate productId in order request: " + item.productId(),
                        Map.of("productId", item.productId().toString())
                );
            }
            canonical.add(new CanonicalRequestItem(item.productId(), item.quantity(), item.expectedUnitPriceCents()));
        }

        canonical.sort(Comparator.comparing(item -> item.productId().toString()));
        return canonical;
    }

    String validateUserId(String rawUserId) {
        if (rawUserId == null || rawUserId.isBlank()) {
            throw new OrderException(HttpStatus.BAD_REQUEST, "MISSING_USER_ID", "X-User-Id header is required");
        }
        String trimmed = rawUserId.trim();
        if (trimmed.length() > MAX_USER_ID_LENGTH || trimmed.chars().anyMatch(Character::isWhitespace)) {
            throw new OrderException(
                    HttpStatus.BAD_REQUEST,
                    "INVALID_USER_ID",
                    "X-User-Id must be 1..64 non-whitespace characters"
            );
        }
        return trimmed;
    }

    String validateIdempotencyKey(String rawKey) {
        if (rawKey == null || rawKey.isBlank()) {
            throw new OrderException(
                    HttpStatus.BAD_REQUEST,
                    "MISSING_IDEMPOTENCY_KEY",
                    "Idempotency-Key header is required"
            );
        }
        String trimmed = rawKey.trim();
        if (trimmed.length() > MAX_IDEMPOTENCY_KEY_LENGTH || trimmed.chars().anyMatch(Character::isWhitespace)) {
            throw new OrderException(
                    HttpStatus.BAD_REQUEST,
                    "INVALID_IDEMPOTENCY_KEY",
                    "Idempotency-Key must be 1..128 non-whitespace characters"
            );
        }
        return trimmed;
    }

    String normalizeOptionalCurrency(String rawCurrency) {
        if (rawCurrency == null || rawCurrency.isBlank()) {
            return null;
        }
        String upper = rawCurrency.trim().toUpperCase(Locale.ROOT);
        if (!upper.matches("^[A-Z]{3}$")) {
            throw new OrderException(
                    HttpStatus.BAD_REQUEST,
                    "INVALID_PARAMETER",
                    "expectedCurrency must be a 3-letter ISO-4217 code"
            );
        }
        return upper;
    }

    static String computeFingerprint(
            String userId,
            String expectedCurrency,
            List<CanonicalRequestItem> sortedItems
    ) {
        StringBuilder sb = new StringBuilder(userId)
                .append('|')
                .append(expectedCurrency == null ? "" : expectedCurrency)
                .append('|');
        for (int i = 0; i < sortedItems.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            CanonicalRequestItem item = sortedItems.get(i);
            sb.append(item.productId()).append(':').append(item.quantity());
            if (item.expectedUnitPriceCents() != null) {
                sb.append(':').append(item.expectedUnitPriceCents());
            }
        }
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(sb.toString().getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 unavailable", ex);
        }
    }

    private String serializeOrderCreatedEvent(UUID eventId, Order order, Instant occurredAt) {
        List<OrderCreatedItemPayload> payloadItems = order.items().stream()
                .map(i -> new OrderCreatedItemPayload(
                        i.productId(), i.sku(), i.nameSnapshot(),
                        i.unitPriceCents(), i.quantity(), i.lineTotalCents()
                ))
                .toList();
        OrderCreatedEventPayload payload = new OrderCreatedEventPayload(
                order.id(),
                order.userId(),
                order.status(),
                order.totalCents(),
                order.currency(),
                order.version(),
                payloadItems
        );
        EventEnvelope<OrderCreatedEventPayload> envelope = new EventEnvelope<>(
                eventId,
                "OrderCreated",
                "order-service",
                occurredAt,
                payload
        );
        try {
            return objectMapper.writeValueAsString(envelope);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize OrderCreated outbox envelope", ex);
        }
    }

    private static OrderResponse toOrderResponse(Order order) {
        List<OrderItemResponse> items = order.items().stream()
                .map(i -> new OrderItemResponse(
                        i.id(), i.productId(), i.sku(), i.nameSnapshot(),
                        i.unitPriceCents(), i.quantity(), i.lineTotalCents()
                ))
                .toList();
        List<OrderStatusHistoryResponse> history = order.history().stream()
                .map(h -> new OrderStatusHistoryResponse(
                        h.id(), h.previousStatus(), h.newStatus(),
                        h.reason(), h.changedBy(), h.createdAt()
                ))
                .toList();
        return new OrderResponse(
                order.id(), order.userId(), order.status(), order.totalCents(),
                order.currency(), order.version(), order.createdAt(), order.updatedAt(),
                items, history
        );
    }

    private static String classifyErrorOutcome(OrderException ex) {
        return switch (ex.getStatus()) {
            case CONFLICT -> "conflict";
            case NOT_FOUND -> "not_found";
            case SERVICE_UNAVAILABLE -> "catalog_error";
            case BAD_REQUEST, UNPROCESSABLE_ENTITY -> "validation_error";
            default -> "error";
        };
    }

    record CanonicalRequestItem(UUID productId, int quantity, Long expectedUnitPriceCents) {
    }

    private record ValidatedCatalogOrder(String currency, List<OrderLine> lines) {
    }

    public record CreateOrderOutcome(OrderResponse response, boolean replayed) {
    }
}
