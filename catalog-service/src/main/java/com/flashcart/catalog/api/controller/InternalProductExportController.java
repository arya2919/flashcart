package com.flashcart.catalog.api.controller;

import com.flashcart.catalog.api.dto.ProductExportBatch;
import com.flashcart.catalog.api.dto.ProductExportCounts;
import com.flashcart.catalog.api.dto.ProductExportItem;
import com.flashcart.catalog.api.error.CatalogException;
import com.flashcart.catalog.domain.ProductEntity;
import com.flashcart.catalog.domain.ProductStatus;
import com.flashcart.catalog.repository.ProductRepository;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.PageRequest;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/internal/products")
public class InternalProductExportController {

    public static final String INTERNAL_TOKEN_HEADER = "X-Internal-Token";
    private static final int DEFAULT_LIMIT = 500;
    private static final int MAX_LIMIT = 1000;

    private final ProductRepository productRepository;
    private final String expectedToken;

    public InternalProductExportController(
            ProductRepository productRepository,
            @Value("${flashcart.internal.token:}") String expectedToken
    ) {
        this.productRepository = productRepository;
        this.expectedToken = expectedToken != null ? expectedToken.trim() : "";
    }

    @GetMapping("/export")
    @Transactional(readOnly = true)
    public ResponseEntity<ProductExportBatch> exportProducts(
            @RequestHeader(name = INTERNAL_TOKEN_HEADER, required = false) String providedToken,
            @RequestParam(name = "afterId", required = false) UUID afterId,
            @RequestParam(name = "limit", required = false) Integer limitParam
    ) {
        enforceFailClosedToken(providedToken);

        int limit = limitParam != null ? limitParam : DEFAULT_LIMIT;
        if (limit < 1 || limit > MAX_LIMIT) {
            throw new CatalogException(
                    HttpStatus.BAD_REQUEST,
                    "INVALID_PARAMETER",
                    "limit must be between 1 and " + MAX_LIMIT
            );
        }

        PageRequest pageRequest = PageRequest.of(0, limit);
        List<ProductEntity> entities = afterId == null
                ? productRepository.findAllByOrderByIdAsc(pageRequest)
                : productRepository.findByIdGreaterThanOrderByIdAsc(afterId, pageRequest);

        List<ProductExportItem> items = entities.stream()
                .map(ProductExportItem::fromEntity)
                .toList();
        UUID nextAfterId = items.isEmpty() ? null : items.getLast().id();
        boolean hasMore = items.size() == limit;

        return ResponseEntity.ok(new ProductExportBatch(items, nextAfterId, hasMore));
    }

    @GetMapping("/export/counts")
    @Transactional(readOnly = true)
    public ResponseEntity<ProductExportCounts> exportCounts(
            @RequestHeader(name = INTERNAL_TOKEN_HEADER, required = false) String providedToken
    ) {
        enforceFailClosedToken(providedToken);

        long active = productRepository.countByStatus(ProductStatus.ACTIVE);
        long inactive = productRepository.countByStatus(ProductStatus.INACTIVE);
        return ResponseEntity.ok(new ProductExportCounts(active + inactive, active, inactive));
    }

    private void enforceFailClosedToken(String providedToken) {
        if (expectedToken.isEmpty()) {
            throw new CatalogException(
                    HttpStatus.UNAUTHORIZED,
                    "UNAUTHORIZED",
                    "Internal export endpoint is disabled: authentication token not configured"
            );
        }
        if (providedToken == null || providedToken.isBlank()) {
            throw new CatalogException(
                    HttpStatus.UNAUTHORIZED,
                    "UNAUTHORIZED",
                    "Missing required internal authentication token"
            );
        }
        byte[] expectedBytes = expectedToken.getBytes(StandardCharsets.UTF_8);
        byte[] providedBytes = providedToken.trim().getBytes(StandardCharsets.UTF_8);
        if (!MessageDigest.isEqual(expectedBytes, providedBytes)) {
            throw new CatalogException(
                    HttpStatus.UNAUTHORIZED,
                    "UNAUTHORIZED",
                    "Invalid internal authentication token"
            );
        }
    }
}
