package com.flashcart.catalog.service;

import com.flashcart.catalog.api.dto.CreateProductRequest;
import com.flashcart.catalog.api.dto.PagedResponse;
import com.flashcart.catalog.api.dto.ProductResponse;
import com.flashcart.catalog.api.dto.UpdateProductRequest;
import com.flashcart.catalog.api.error.CatalogException;
import com.flashcart.catalog.domain.ProductEntity;
import com.flashcart.catalog.domain.ProductStatus;
import com.flashcart.catalog.outbox.OutboxService;
import com.flashcart.catalog.repository.CategoryRepository;
import com.flashcart.catalog.repository.ProductRepository;
import com.flashcart.common.event.catalog.CatalogEventContract;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

@Service
public class ProductService {

    private static final Pattern SKU_PATTERN = Pattern.compile("^[A-Z0-9][A-Z0-9_-]{1,63}$");
    private static final Set<String> SUPPORTED_CURRENCIES = Set.of("USD", "EUR", "GBP", "INR");
    private static final Set<String> ALLOWED_SORT_FIELDS = Set.of("createdAt", "priceCents", "name", "sku");
    private static final int MAX_PAGE_SIZE = 100;

    private final ProductRepository productRepository;
    private final CategoryRepository categoryRepository;
    private final IdempotencyService idempotencyService;
    private final OutboxService outboxService;

    public ProductService(
            ProductRepository productRepository,
            CategoryRepository categoryRepository,
            IdempotencyService idempotencyService,
            OutboxService outboxService
    ) {
        this.productRepository = productRepository;
        this.categoryRepository = categoryRepository;
        this.idempotencyService = idempotencyService;
        this.outboxService = outboxService;
    }

    @Transactional
    public IdempotencyResult<ProductResponse> createProduct(String idempotencyKey, CreateProductRequest request) {
        String normalizedSku = normalizeAndValidateSku(request.sku());
        String normalizedName = request.name().trim();
        String description = request.description() != null ? request.description() : "";
        String normalizedCurrency = normalizeAndValidateCurrency(request.currency());

        CreateProductRequest canonical = new CreateProductRequest(
                normalizedSku,
                normalizedName,
                description,
                request.priceCents(),
                normalizedCurrency,
                request.categoryId()
        );

        return idempotencyService.execute(
                idempotencyKey,
                "POST",
                "CREATE_PRODUCT",
                null,
                canonical,
                null,
                ProductResponse.class,
                () -> {
                    ensureCategoryExists(canonical.categoryId());
                    Instant now = Instant.now();
                    ProductEntity entity = new ProductEntity(
                            UUID.randomUUID(),
                            canonical.sku(),
                            canonical.name(),
                            canonical.description(),
                            canonical.priceCents(),
                            canonical.currency(),
                            canonical.categoryId(),
                            ProductStatus.ACTIVE,
                            now
                    );
                    ProductEntity saved = productRepository.saveAndFlush(entity);
                    outboxService.recordProductEvent(CatalogEventContract.EVENT_PRODUCT_CREATED, saved);
                    return new IdempotencyResult<>(
                            HttpStatus.CREATED.value(),
                            "/products/" + saved.getId(),
                            toResponse(saved),
                            false
                    );
                }
        );
    }

    @Transactional(readOnly = true)
    public ProductResponse getActiveProduct(UUID id) {
        ProductEntity entity = productRepository.findByIdAndStatus(id, ProductStatus.ACTIVE)
                .orElseThrow(() -> new CatalogException(
                        HttpStatus.NOT_FOUND,
                        "PRODUCT_NOT_FOUND",
                        "Active product not found: " + id
                ));
        return toResponse(entity);
    }

    @Transactional
    public IdempotencyResult<ProductResponse> updateProduct(
            String idempotencyKey,
            UUID id,
            UpdateProductRequest request
    ) {
        String normalizedSku = normalizeAndValidateSku(request.sku());
        String normalizedName = request.name().trim();
        String description = request.description() != null ? request.description() : "";
        String normalizedCurrency = normalizeAndValidateCurrency(request.currency());

        UpdateProductRequest canonical = new UpdateProductRequest(
                normalizedSku,
                normalizedName,
                description,
                request.priceCents(),
                normalizedCurrency,
                request.categoryId(),
                request.version()
        );

        return idempotencyService.execute(
                idempotencyKey,
                "PUT",
                "UPDATE_PRODUCT",
                id.toString(),
                canonical,
                canonical.version(),
                ProductResponse.class,
                () -> {
                    ProductEntity entity = productRepository.findById(id)
                            .orElseThrow(() -> new CatalogException(
                                    HttpStatus.NOT_FOUND,
                                    "PRODUCT_NOT_FOUND",
                                    "Product not found: " + id
                            ));
                    if (entity.getStatus() != ProductStatus.ACTIVE) {
                        throw new CatalogException(
                                HttpStatus.CONFLICT,
                                "PRODUCT_INACTIVE",
                                "Cannot update inactive product: " + id
                        );
                    }
                    if (!entity.getVersion().equals(canonical.version())) {
                        throw new CatalogException(
                                HttpStatus.CONFLICT,
                                "OPTIMISTIC_LOCK_CONFLICT",
                                "Expected version " + canonical.version() + " does not match current version"
                        );
                    }
                    ensureCategoryExists(canonical.categoryId());
                    if (isNoOpUpdate(entity, canonical)) {
                        return new IdempotencyResult<>(
                                HttpStatus.OK.value(),
                                null,
                                toResponse(entity),
                                false
                        );
                    }
                    entity.updateDetails(
                            canonical.sku(),
                            canonical.name(),
                            canonical.description(),
                            canonical.priceCents(),
                            canonical.currency(),
                            canonical.categoryId(),
                            Instant.now()
                    );
                    ProductEntity saved = productRepository.saveAndFlush(entity);
                    outboxService.recordProductEvent(CatalogEventContract.EVENT_PRODUCT_UPDATED, saved);
                    return new IdempotencyResult<>(
                            HttpStatus.OK.value(),
                            null,
                            toResponse(saved),
                            false
                    );
                }
        );
    }

    @Transactional
    public IdempotencyResult<Void> softDeleteProduct(String idempotencyKey, UUID id) {
        return idempotencyService.execute(
                idempotencyKey,
                "DELETE",
                "DELETE_PRODUCT",
                id.toString(),
                null,
                null,
                Void.class,
                () -> {
                    ProductEntity entity = productRepository.findById(id)
                            .orElseThrow(() -> new CatalogException(
                                    HttpStatus.NOT_FOUND,
                                    "PRODUCT_NOT_FOUND",
                                    "Product not found: " + id
                            ));
                    if (entity.getStatus() == ProductStatus.ACTIVE) {
                        entity.deactivate(Instant.now());
                        ProductEntity saved = productRepository.saveAndFlush(entity);
                        outboxService.recordProductEvent(CatalogEventContract.EVENT_PRODUCT_DEACTIVATED, saved);
                    }
                    return new IdempotencyResult<>(HttpStatus.NO_CONTENT.value(), null, null, false);
                }
        );
    }

    @Transactional(readOnly = true)
    public PagedResponse<ProductResponse> listActiveProducts(UUID categoryId, int page, int size, String sortParam) {
        if (page < 0) {
            throw new CatalogException(HttpStatus.BAD_REQUEST, "INVALID_PARAMETER", "page must be >= 0");
        }
        if (size < 1 || size > MAX_PAGE_SIZE) {
            throw new CatalogException(
                    HttpStatus.BAD_REQUEST,
                    "INVALID_PARAMETER",
                    "size must be between 1 and " + MAX_PAGE_SIZE
            );
        }
        Sort sort = parseSort(sortParam);
        Pageable pageable = PageRequest.of(page, size, sort);

        Page<ProductEntity> result = categoryId != null
                ? productRepository.findByStatusAndCategoryId(ProductStatus.ACTIVE, categoryId, pageable)
                : productRepository.findByStatus(ProductStatus.ACTIVE, pageable);

        List<ProductResponse> items = result.getContent().stream().map(this::toResponse).toList();
        return new PagedResponse<>(
                items,
                result.getNumber(),
                result.getSize(),
                result.getTotalElements(),
                result.getTotalPages(),
                result.hasNext(),
                result.hasPrevious()
        );
    }

    private boolean isNoOpUpdate(ProductEntity entity, UpdateProductRequest canonical) {
        return Objects.equals(entity.getSku(), canonical.sku())
                && Objects.equals(entity.getName(), canonical.name())
                && Objects.equals(entity.getDescription(), canonical.description())
                && entity.getPriceCents() == canonical.priceCents()
                && Objects.equals(entity.getCurrency(), canonical.currency())
                && Objects.equals(entity.getCategoryId(), canonical.categoryId());
    }

    private void ensureCategoryExists(UUID categoryId) {
        if (!categoryRepository.existsById(categoryId)) {
            throw new CatalogException(
                    HttpStatus.NOT_FOUND,
                    "CATEGORY_NOT_FOUND",
                    "Category not found: " + categoryId
            );
        }
    }

    private String normalizeAndValidateSku(String rawSku) {
        String normalized = rawSku.trim().toUpperCase(Locale.ROOT);
        if (!SKU_PATTERN.matcher(normalized).matches()) {
            throw new CatalogException(
                    HttpStatus.BAD_REQUEST,
                    "INVALID_SKU",
                    "SKU must be 2-64 uppercase alphanumeric characters, hyphens, or underscores"
            );
        }
        return normalized;
    }

    private String normalizeAndValidateCurrency(String rawCurrency) {
        String normalized = rawCurrency.trim().toUpperCase(Locale.ROOT);
        if (!SUPPORTED_CURRENCIES.contains(normalized)) {
            throw new CatalogException(
                    HttpStatus.BAD_REQUEST,
                    "UNSUPPORTED_CURRENCY",
                    "Unsupported currency: " + normalized + ". Supported: USD, EUR, GBP, INR"
            );
        }
        return normalized;
    }

    private Sort parseSort(String sortParam) {
        if (sortParam == null || sortParam.isBlank()) {
            return Sort.by(Sort.Order.desc("createdAt"), Sort.Order.desc("id"));
        }
        String[] parts = sortParam.split(",", -1);
        if (parts.length > 2) {
            throw new CatalogException(HttpStatus.BAD_REQUEST, "INVALID_PARAMETER", "Invalid sort parameter: " + sortParam);
        }
        String field = parts[0].trim();
        if (!ALLOWED_SORT_FIELDS.contains(field)) {
            throw new CatalogException(
                    HttpStatus.BAD_REQUEST,
                    "INVALID_PARAMETER",
                    "Unsupported sort field: " + field + ". Allowed: " + ALLOWED_SORT_FIELDS
            );
        }
        Sort.Direction direction = Sort.Direction.DESC;
        if (parts.length == 2) {
            String dir = parts[1].trim().toLowerCase(Locale.ROOT);
            if ("asc".equals(dir)) {
                direction = Sort.Direction.ASC;
            } else if ("desc".equals(dir)) {
                direction = Sort.Direction.DESC;
            } else {
                throw new CatalogException(
                        HttpStatus.BAD_REQUEST,
                        "INVALID_PARAMETER",
                        "Invalid sort direction: " + parts[1] + ". Allowed: asc, desc"
                );
            }
        }
        return Sort.by(new Sort.Order(direction, field), new Sort.Order(direction, "id"));
    }

    private ProductResponse toResponse(ProductEntity entity) {
        return new ProductResponse(
                entity.getId(),
                entity.getSku(),
                entity.getName(),
                entity.getDescription(),
                entity.getPriceCents(),
                entity.getCurrency(),
                entity.getCategoryId(),
                entity.getStatus(),
                entity.getVersion() != null ? entity.getVersion() : 0L,
                entity.getCreatedAt(),
                entity.getUpdatedAt()
        );
    }
}
