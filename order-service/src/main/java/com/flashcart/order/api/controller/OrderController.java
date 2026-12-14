package com.flashcart.order.api.controller;

import com.flashcart.order.api.dto.CreateOrderRequest;
import com.flashcart.order.api.dto.OrderResponse;
import com.flashcart.order.api.dto.OrderSummaryResponse;
import com.flashcart.order.api.dto.PagedResponse;
import com.flashcart.order.api.error.OrderException;
import com.flashcart.order.dlt.DltReplayProperties;
import com.flashcart.order.service.OrderService;
import com.flashcart.order.service.OrderService.CreateOrderOutcome;
import com.flashcart.order.sse.OrderSseService;
import com.flashcart.order.tracking.OrderTrackingDtos.OrderStatusResponse;
import com.flashcart.order.tracking.OrderTrackingDtos.OrderTimelineResponse;
import com.flashcart.order.tracking.OrderTrackingService;
import com.flashcart.order.tracking.OrderTrackingService.StatusLookupResult;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.UUID;

@RestController
@RequestMapping("/orders")
public class OrderController {

    public static final String USER_ID_HEADER = "X-User-Id";
    public static final String IDEMPOTENCY_KEY_HEADER = "Idempotency-Key";
    public static final String ADMIN_TOKEN_HEADER = "X-Admin-Token";
    public static final String LAST_EVENT_ID_HEADER = "Last-Event-ID";

    private final OrderService orderService;
    private final OrderTrackingService trackingService;
    private final OrderSseService sseService;
    private final DltReplayProperties adminProperties;

    public OrderController(
            OrderService orderService,
            OrderTrackingService trackingService,
            OrderSseService sseService,
            DltReplayProperties adminProperties
    ) {
        this.orderService = orderService;
        this.trackingService = trackingService;
        this.sseService = sseService;
        this.adminProperties = adminProperties;
    }

    @PostMapping
    public ResponseEntity<OrderResponse> createOrder(
            @RequestHeader(USER_ID_HEADER) String userId,
            @RequestHeader(IDEMPOTENCY_KEY_HEADER) String idempotencyKey,
            @RequestBody CreateOrderRequest request
    ) {
        CreateOrderOutcome outcome = orderService.createOrder(userId, idempotencyKey, request);
        HttpStatus status = outcome.replayed() ? HttpStatus.OK : HttpStatus.ACCEPTED;
        return ResponseEntity.status(status).body(outcome.response());
    }

    @GetMapping("/{id}")
    public ResponseEntity<OrderResponse> getOrder(
            @RequestHeader(USER_ID_HEADER) String userId,
            @PathVariable("id") UUID orderId
    ) {
        return ResponseEntity.ok(orderService.getOrder(userId, orderId));
    }

    @GetMapping
    public ResponseEntity<PagedResponse<OrderSummaryResponse>> listOrders(
            @RequestHeader(USER_ID_HEADER) String userId,
            @RequestParam(name = "page", defaultValue = "0") int page,
            @RequestParam(name = "size", defaultValue = "20") int size
    ) {
        return ResponseEntity.ok(orderService.listOrders(userId, page, size));
    }

    @GetMapping("/{id}/status")
    public ResponseEntity<OrderStatusResponse> getOrderStatus(
            @RequestHeader(USER_ID_HEADER) String userId,
            @RequestHeader(value = HttpHeaders.IF_NONE_MATCH, required = false) String ifNoneMatch,
            @PathVariable("id") UUID orderId
    ) {
        StatusLookupResult result = trackingService.getCustomerStatus(userId, orderId, ifNoneMatch);
        ResponseEntity.BodyBuilder builder = ResponseEntity
                .status(result.notModified() ? HttpStatus.NOT_MODIFIED : HttpStatus.OK)
                .cacheControl(CacheControl.noCache().cachePrivate())
                .eTag(result.etag())
                .varyBy(USER_ID_HEADER);
        return result.notModified() ? builder.build() : builder.body(result.response());
    }

    @GetMapping(value = "/{id}/events", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public ResponseEntity<SseEmitter> streamOrderEvents(
            @RequestHeader(USER_ID_HEADER) String userId,
            @RequestHeader(value = LAST_EVENT_ID_HEADER, required = false) String lastEventId,
            @PathVariable("id") UUID orderId
    ) {
        SseEmitter emitter = sseService.subscribe(userId, orderId, lastEventId);
        return ResponseEntity.ok()
                .contentType(MediaType.TEXT_EVENT_STREAM)
                .header(HttpHeaders.CACHE_CONTROL, "no-cache, no-transform")
                .header("X-Accel-Buffering", "no")
                .varyBy(USER_ID_HEADER)
                .body(emitter);
    }

    @GetMapping("/{id}/timeline")
    public ResponseEntity<OrderTimelineResponse> getAdminTimeline(
            @RequestHeader(value = ADMIN_TOKEN_HEADER, required = false) String providedToken,
            @PathVariable("id") UUID orderId
    ) {
        verifyAdminToken(providedToken);
        return ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .body(trackingService.getAdminTimeline(orderId));
    }

    private void verifyAdminToken(String providedToken) {
        String configuredToken = adminProperties.admin().token();
        if (configuredToken == null || configuredToken.isBlank()) {
            throw new OrderException(
                    HttpStatus.SERVICE_UNAVAILABLE,
                    "ADMIN_AUTH_UNCONFIGURED",
                    "ORDER_ADMIN_TOKEN is not configured; admin timeline endpoint is fail-closed"
            );
        }
        if (providedToken == null || !MessageDigest.isEqual(
                configuredToken.getBytes(StandardCharsets.UTF_8),
                providedToken.getBytes(StandardCharsets.UTF_8)
        )) {
            throw new OrderException(
                    HttpStatus.UNAUTHORIZED,
                    "UNAUTHORIZED",
                    "Missing or invalid X-Admin-Token"
            );
        }
    }
}
