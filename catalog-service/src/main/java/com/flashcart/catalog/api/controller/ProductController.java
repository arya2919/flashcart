package com.flashcart.catalog.api.controller;

import com.flashcart.catalog.api.dto.CreateProductRequest;
import com.flashcart.catalog.api.dto.PagedResponse;
import com.flashcart.catalog.api.dto.ProductResponse;
import com.flashcart.catalog.api.dto.UpdateProductRequest;
import com.flashcart.catalog.service.IdempotencyResult;
import com.flashcart.catalog.service.ProductService;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.net.URI;
import java.util.UUID;

@RestController
@RequestMapping("/products")
public class ProductController {

    private final ProductService productService;

    public ProductController(ProductService productService) {
        this.productService = productService;
    }

    @PostMapping
    public ResponseEntity<ProductResponse> createProduct(
            @RequestHeader(name = "Idempotency-Key") String idempotencyKey,
            @Valid @RequestBody CreateProductRequest request
    ) {
        return toResponseEntity(productService.createProduct(idempotencyKey, request));
    }

    @GetMapping("/{id}")
    public ResponseEntity<ProductResponse> getProduct(@PathVariable UUID id) {
        return ResponseEntity.ok(productService.getActiveProduct(id));
    }

    @PutMapping("/{id}")
    public ResponseEntity<ProductResponse> updateProduct(
            @RequestHeader(name = "Idempotency-Key") String idempotencyKey,
            @PathVariable UUID id,
            @Valid @RequestBody UpdateProductRequest request
    ) {
        return toResponseEntity(productService.updateProduct(idempotencyKey, id, request));
    }

    @DeleteMapping("/{id}")
    public ResponseEntity<Void> deleteProduct(
            @RequestHeader(name = "Idempotency-Key") String idempotencyKey,
            @PathVariable UUID id
    ) {
        return toResponseEntity(productService.softDeleteProduct(idempotencyKey, id));
    }

    @GetMapping
    public ResponseEntity<PagedResponse<ProductResponse>> listProducts(
            @RequestParam(required = false) UUID categoryId,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size,
            @RequestParam(required = false) String sort
    ) {
        return ResponseEntity.ok(productService.listActiveProducts(categoryId, page, size, sort));
    }

    private <T> ResponseEntity<T> toResponseEntity(IdempotencyResult<T> result) {
        ResponseEntity.BodyBuilder builder = ResponseEntity.status(result.status());
        if (result.location() != null) {
            builder.location(URI.create(result.location()));
        }
        return result.body() != null ? builder.body(result.body()) : builder.build();
    }
}
