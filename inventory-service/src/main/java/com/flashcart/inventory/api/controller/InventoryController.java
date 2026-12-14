package com.flashcart.inventory.api.controller;

import com.flashcart.inventory.api.dto.ReservationOrderResponse;
import com.flashcart.inventory.api.dto.ReserveRequest;
import com.flashcart.inventory.api.dto.StockItemResponse;
import com.flashcart.inventory.api.dto.UpsertStockRequest;
import com.flashcart.inventory.service.InventoryService;
import com.flashcart.inventory.service.InventoryService.ReserveOutcome;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@RestController
@RequestMapping("/inventory")
public class InventoryController {

    public static final String IDEMPOTENCY_KEY_HEADER = "Idempotency-Key";

    private final InventoryService inventoryService;

    public InventoryController(InventoryService inventoryService) {
        this.inventoryService = inventoryService;
    }

    @PostMapping("/reservations")
    public ResponseEntity<ReservationOrderResponse> reserve(
            @RequestHeader(name = IDEMPOTENCY_KEY_HEADER) String idempotencyKey,
            @Valid @RequestBody ReserveRequest request
    ) {
        ReserveOutcome outcome = inventoryService.reserve(request, idempotencyKey);
        HttpStatus status = outcome.replayed() ? HttpStatus.OK : HttpStatus.CREATED;
        return ResponseEntity.status(status).body(outcome.response());
    }

    @PostMapping("/reservations/{orderId}/confirm")
    public ResponseEntity<ReservationOrderResponse> confirm(
            @PathVariable UUID orderId,
            @RequestHeader(name = IDEMPOTENCY_KEY_HEADER, required = false) String idempotencyKey
    ) {
        return ResponseEntity.ok(inventoryService.confirm(orderId));
    }

    @DeleteMapping("/reservations/{orderId}")
    public ResponseEntity<ReservationOrderResponse> release(
            @PathVariable UUID orderId,
            @RequestHeader(name = IDEMPOTENCY_KEY_HEADER, required = false) String idempotencyKey
    ) {
        return ResponseEntity.ok(inventoryService.release(orderId));
    }

    @GetMapping("/{sku}")
    public ResponseEntity<StockItemResponse> getStock(@PathVariable String sku) {
        return ResponseEntity.ok(inventoryService.getStock(sku));
    }

    @PutMapping("/{sku}")
    public ResponseEntity<StockItemResponse> upsertStock(
            @PathVariable String sku,
            @Valid @RequestBody UpsertStockRequest request
    ) {
        return ResponseEntity.ok(inventoryService.upsertStock(sku, request.onHand()));
    }
}
