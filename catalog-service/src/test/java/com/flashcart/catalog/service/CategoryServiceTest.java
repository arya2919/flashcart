package com.flashcart.catalog.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.flashcart.catalog.api.dto.CategoryResponse;
import com.flashcart.catalog.api.dto.CreateCategoryRequest;
import com.flashcart.catalog.api.error.CatalogException;
import com.flashcart.catalog.domain.CategoryEntity;
import com.flashcart.catalog.domain.IdempotencyKeyEntity;
import com.flashcart.catalog.domain.IdempotencyKeyId;
import com.flashcart.catalog.repository.CategoryRepository;
import com.flashcart.catalog.repository.IdempotencyKeyRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.domain.Sort;
import org.springframework.http.HttpStatus;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class CategoryServiceTest {

    @Mock
    private CategoryRepository categoryRepository;

    @Mock
    private IdempotencyKeyRepository idempotencyKeyRepository;

    private ObjectMapper objectMapper;
    private CategoryService categoryService;

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
        IdempotencyService idempotencyService = new IdempotencyService(idempotencyKeyRepository, objectMapper);
        categoryService = new CategoryService(categoryRepository, idempotencyService);
    }

    @Test
    void createCategoryTrimsNamePersistsAndMarksIdempotencyCompleted() {
        when(idempotencyKeyRepository.tryClaim(eq("cat-key-1"), eq("CREATE_CATEGORY"), anyString())).thenReturn(1);
        when(categoryRepository.saveAndFlush(any(CategoryEntity.class))).thenAnswer(inv -> inv.getArgument(0));

        IdempotencyResult<CategoryResponse> result = categoryService.createCategory(
                "cat-key-1",
                new CreateCategoryRequest("  Electronics  ", null)
        );

        assertThat(result.status()).isEqualTo(201);
        assertThat(result.replayed()).isFalse();
        assertThat(result.body().name()).isEqualTo("Electronics");
        assertThat(result.body().parentId()).isNull();
        assertThat(result.location()).isEqualTo("/categories/" + result.body().id());
        verify(idempotencyKeyRepository).markCompleted(
                eq("cat-key-1"), eq("CREATE_CATEGORY"), eq(201), eq(result.location()), anyString()
        );
    }

    @Test
    void createCategoryWithExistingParentSucceeds() {
        UUID parentId = UUID.randomUUID();
        when(idempotencyKeyRepository.tryClaim(eq("cat-key-child"), eq("CREATE_CATEGORY"), anyString())).thenReturn(1);
        when(categoryRepository.existsById(parentId)).thenReturn(true);
        when(categoryRepository.saveAndFlush(any(CategoryEntity.class))).thenAnswer(inv -> inv.getArgument(0));

        IdempotencyResult<CategoryResponse> result = categoryService.createCategory(
                "cat-key-child",
                new CreateCategoryRequest("Audio", parentId)
        );

        assertThat(result.status()).isEqualTo(201);
        assertThat(result.body().parentId()).isEqualTo(parentId);
        verify(categoryRepository).existsById(parentId);
    }

    @Test
    void createCategoryThrows404WhenParentDoesNotExist() {
        UUID missingParentId = UUID.randomUUID();
        when(idempotencyKeyRepository.tryClaim(eq("cat-key-404"), eq("CREATE_CATEGORY"), anyString())).thenReturn(1);
        when(categoryRepository.existsById(missingParentId)).thenReturn(false);

        assertThatThrownBy(() -> categoryService.createCategory(
                "cat-key-404",
                new CreateCategoryRequest("Audio", missingParentId)
        ))
                .isInstanceOf(CatalogException.class)
                .extracting("status", "errorCode")
                .containsExactly(HttpStatus.NOT_FOUND, "CATEGORY_NOT_FOUND");

        verify(categoryRepository, never()).saveAndFlush(any());
        verify(idempotencyKeyRepository, never()).markCompleted(anyString(), anyString(), anyInt(), any(), any());
    }

    @Test
    void createCategoryReplaysStoredResponseWhenKeyAlreadyCompleted() throws Exception {
        ArgumentCaptor<String> hashCaptor = ArgumentCaptor.forClass(String.class);
        when(idempotencyKeyRepository.tryClaim(eq("cat-key-replay"), eq("CREATE_CATEGORY"), hashCaptor.capture()))
                .thenReturn(1)
                .thenReturn(0);
        when(categoryRepository.saveAndFlush(any(CategoryEntity.class))).thenAnswer(inv -> inv.getArgument(0));

        IdempotencyResult<CategoryResponse> first = categoryService.createCategory(
                "cat-key-replay",
                new CreateCategoryRequest("Books", null)
        );

        IdempotencyKeyEntity stored = mock(IdempotencyKeyEntity.class);
        when(stored.getRequestHash()).thenReturn(hashCaptor.getValue());
        when(stored.getStatus()).thenReturn("COMPLETED");
        when(stored.getResponseStatus()).thenReturn(201);
        when(stored.getResponseLocation()).thenReturn(first.location());
        when(stored.getResponseBody()).thenReturn(objectMapper.writeValueAsString(first.body()));
        when(idempotencyKeyRepository.findById(new IdempotencyKeyId("cat-key-replay", "CREATE_CATEGORY")))
                .thenReturn(Optional.of(stored));

        IdempotencyResult<CategoryResponse> replayed = categoryService.createCategory(
                "cat-key-replay",
                new CreateCategoryRequest("  Books  ", null)
        );

        assertThat(replayed.replayed()).isTrue();
        assertThat(replayed.status()).isEqualTo(201);
        assertThat(replayed.location()).isEqualTo(first.location());
        assertThat(replayed.body()).isEqualTo(first.body());
    }

    @Test
    void createCategoryThrows409OnIdempotencyConflict() {
        IdempotencyKeyEntity stored = mock(IdempotencyKeyEntity.class);
        when(stored.getRequestHash()).thenReturn("f".repeat(64));
        when(idempotencyKeyRepository.tryClaim(eq("cat-key-conflict"), eq("CREATE_CATEGORY"), anyString()))
                .thenReturn(0);
        when(idempotencyKeyRepository.findById(new IdempotencyKeyId("cat-key-conflict", "CREATE_CATEGORY")))
                .thenReturn(Optional.of(stored));

        assertThatThrownBy(() -> categoryService.createCategory(
                "cat-key-conflict",
                new CreateCategoryRequest("Books", null)
        ))
                .isInstanceOf(CatalogException.class)
                .extracting("status", "errorCode")
                .containsExactly(HttpStatus.CONFLICT, "IDEMPOTENCY_CONFLICT");

        verify(categoryRepository, never()).saveAndFlush(any());
    }

    @Test
    void listCategoriesUsesDeterministicNameAscIdAscSort() {
        UUID id1 = UUID.randomUUID();
        UUID id2 = UUID.randomUUID();
        Sort expectedSort = Sort.by(Sort.Order.asc("name"), Sort.Order.asc("id"));
        when(categoryRepository.findAll(expectedSort)).thenReturn(List.of(
                new CategoryEntity(id1, "Audio", null),
                new CategoryEntity(id2, "Electronics", null)
        ));

        List<CategoryResponse> result = categoryService.listCategories();

        assertThat(result).containsExactly(
                new CategoryResponse(id1, "Audio", null),
                new CategoryResponse(id2, "Electronics", null)
        );
        verify(categoryRepository).findAll(expectedSort);
    }
}
