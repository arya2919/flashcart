package com.flashcart.catalog.service;

import com.flashcart.catalog.api.dto.CategoryResponse;
import com.flashcart.catalog.api.dto.CreateCategoryRequest;
import com.flashcart.catalog.api.error.CatalogException;
import com.flashcart.catalog.domain.CategoryEntity;
import com.flashcart.catalog.repository.CategoryRepository;
import org.springframework.data.domain.Sort;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.UUID;

@Service
public class CategoryService {

    private static final Sort DEFAULT_SORT = Sort.by(
            Sort.Order.asc("name"),
            Sort.Order.asc("id")
    );

    private final CategoryRepository categoryRepository;
    private final IdempotencyService idempotencyService;

    public CategoryService(CategoryRepository categoryRepository, IdempotencyService idempotencyService) {
        this.categoryRepository = categoryRepository;
        this.idempotencyService = idempotencyService;
    }

    @Transactional
    public IdempotencyResult<CategoryResponse> createCategory(String idempotencyKey, CreateCategoryRequest request) {
        String normalizedName = request.name().trim();
        CreateCategoryRequest canonical = new CreateCategoryRequest(normalizedName, request.parentId());

        return idempotencyService.execute(
                idempotencyKey,
                "POST",
                "CREATE_CATEGORY",
                null,
                canonical,
                null,
                CategoryResponse.class,
                () -> {
                    if (canonical.parentId() != null && !categoryRepository.existsById(canonical.parentId())) {
                        throw new CatalogException(
                                HttpStatus.NOT_FOUND,
                                "CATEGORY_NOT_FOUND",
                                "Parent category not found: " + canonical.parentId()
                        );
                    }
                    CategoryEntity saved = categoryRepository.saveAndFlush(
                            new CategoryEntity(UUID.randomUUID(), canonical.name(), canonical.parentId())
                    );
                    CategoryResponse response = toResponse(saved);
                    return new IdempotencyResult<>(
                            HttpStatus.CREATED.value(),
                            "/categories/" + saved.getId(),
                            response,
                            false
                    );
                }
        );
    }

    @Transactional(readOnly = true)
    public List<CategoryResponse> listCategories() {
        return categoryRepository.findAll(DEFAULT_SORT)
                .stream()
                .map(this::toResponse)
                .toList();
    }

    private CategoryResponse toResponse(CategoryEntity entity) {
        return new CategoryResponse(entity.getId(), entity.getName(), entity.getParentId());
    }
}
