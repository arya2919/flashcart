package com.flashcart.catalog.api.controller;

import com.flashcart.catalog.api.dto.CategoryResponse;
import com.flashcart.catalog.api.dto.CreateCategoryRequest;
import com.flashcart.catalog.api.error.CatalogException;
import com.flashcart.catalog.api.error.GlobalExceptionHandler;
import com.flashcart.catalog.service.CategoryService;
import com.flashcart.catalog.service.IdempotencyResult;
import org.hibernate.exception.ConstraintViolationException;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.sql.SQLException;
import java.util.List;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(controllers = CategoryController.class)
@Import(GlobalExceptionHandler.class)
class CategoryControllerTest {

    private final MockMvc mockMvc;

    @MockitoBean
    private CategoryService categoryService;

    @Autowired
    CategoryControllerTest(MockMvc mockMvc) {
        this.mockMvc = mockMvc;
    }

    @Test
    void createCategoryReturns201WithLocationAndBody() throws Exception {
        UUID categoryId = UUID.fromString("11111111-1111-1111-1111-111111111111");
        CategoryResponse response = new CategoryResponse(categoryId, "Electronics", null);
        when(categoryService.createCategory(
                eq("cat-key-1"),
                eq(new CreateCategoryRequest("Electronics", null))
        )).thenReturn(new IdempotencyResult<>(201, "/categories/" + categoryId, response, false));

        mockMvc.perform(post("/categories")
                        .header("Idempotency-Key", "cat-key-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "name": "Electronics",
                                  "parentId": null
                                }
                                """))
                .andExpect(status().isCreated())
                .andExpect(header().string(HttpHeaders.LOCATION, "/categories/" + categoryId))
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
                .andExpect(jsonPath("$.id").value(categoryId.toString()))
                .andExpect(jsonPath("$.name").value("Electronics"))
                .andExpect(jsonPath("$.parentId").isEmpty());

        verify(categoryService).createCategory("cat-key-1", new CreateCategoryRequest("Electronics", null));
    }

    @Test
    void createCategoryReplaysStoredResultWithParentId() throws Exception {
        UUID parentId = UUID.fromString("11111111-1111-1111-1111-111111111111");
        UUID childId = UUID.fromString("22222222-2222-2222-2222-222222222222");
        CategoryResponse response = new CategoryResponse(childId, "Audio", parentId);
        when(categoryService.createCategory(
                eq("cat-key-replay"),
                eq(new CreateCategoryRequest("Audio", parentId))
        )).thenReturn(new IdempotencyResult<>(201, "/categories/" + childId, response, true));

        mockMvc.perform(post("/categories")
                        .header("Idempotency-Key", "cat-key-replay")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "name": "Audio",
                                  "parentId": "11111111-1111-1111-1111-111111111111"
                                }
                                """))
                .andExpect(status().isCreated())
                .andExpect(header().string(HttpHeaders.LOCATION, "/categories/" + childId))
                .andExpect(jsonPath("$.id").value(childId.toString()))
                .andExpect(jsonPath("$.name").value("Audio"))
                .andExpect(jsonPath("$.parentId").value(parentId.toString()));
    }

    @Test
    void createCategoryReturns400WhenIdempotencyKeyHeaderIsMissing() throws Exception {
        mockMvc.perform(post("/categories")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "name": "Electronics"
                                }
                                """))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.errorCode").value("MISSING_IDEMPOTENCY_KEY"))
                .andExpect(jsonPath("$.instance").value("/categories"));

        verifyNoInteractions(categoryService);
    }

    @Test
    void createCategoryReturns400WhenNameIsBlank() throws Exception {
        mockMvc.perform(post("/categories")
                        .header("Idempotency-Key", "cat-key-blank")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "name": "   "
                                }
                                """))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.errorCode").value("VALIDATION_ERROR"))
                .andExpect(jsonPath("$.errors.name").value("Category name must not be blank"));

        verifyNoInteractions(categoryService);
    }

    @Test
    void createCategoryReturns400WhenParentIdIsMalformedUuid() throws Exception {
        mockMvc.perform(post("/categories")
                        .header("Idempotency-Key", "cat-key-bad-uuid")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "name": "Audio",
                                  "parentId": "not-a-uuid"
                                }
                                """))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.errorCode").value("INVALID_PARAMETER"));

        verifyNoInteractions(categoryService);
    }

    @Test
    void createCategoryReturns404WhenParentCategoryDoesNotExist() throws Exception {
        UUID missingParentId = UUID.fromString("33333333-3333-3333-3333-333333333333");
        when(categoryService.createCategory(eq("cat-key-missing-parent"), any(CreateCategoryRequest.class)))
                .thenThrow(new CatalogException(
                        HttpStatus.NOT_FOUND,
                        "CATEGORY_NOT_FOUND",
                        "Parent category not found: " + missingParentId
                ));

        mockMvc.perform(post("/categories")
                        .header("Idempotency-Key", "cat-key-missing-parent")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "name": "Audio",
                                  "parentId": "33333333-3333-3333-3333-333333333333"
                                }
                                """))
                .andExpect(status().isNotFound())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.errorCode").value("CATEGORY_NOT_FOUND"));
    }

    @Test
    void createCategoryReturns409OnDuplicateCategoryConstraint() throws Exception {
        ConstraintViolationException cve = new ConstraintViolationException(
                "duplicate key value violates unique constraint",
                new SQLException("duplicate key"),
                "uq_category_parent_name"
        );
        when(categoryService.createCategory(eq("cat-key-dup"), any(CreateCategoryRequest.class)))
                .thenThrow(new DataIntegrityViolationException("duplicate category", cve));

        mockMvc.perform(post("/categories")
                        .header("Idempotency-Key", "cat-key-dup")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "name": "Electronics"
                                }
                                """))
                .andExpect(status().isConflict())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.errorCode").value("DUPLICATE_CATEGORY"));
    }

    @Test
    void createCategoryReturns409OnIdempotencyConflict() throws Exception {
        when(categoryService.createCategory(eq("cat-key-conflict"), any(CreateCategoryRequest.class)))
                .thenThrow(new CatalogException(
                        HttpStatus.CONFLICT,
                        "IDEMPOTENCY_CONFLICT",
                        "Idempotency-Key was already used with a different request payload"
                ));

        mockMvc.perform(post("/categories")
                        .header("Idempotency-Key", "cat-key-conflict")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "name": "Books"
                                }
                                """))
                .andExpect(status().isConflict())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.errorCode").value("IDEMPOTENCY_CONFLICT"));
    }

    @Test
    void listCategoriesReturns200WithFlatJsonArray() throws Exception {
        UUID rootId = UUID.fromString("11111111-1111-1111-1111-111111111111");
        UUID childId = UUID.fromString("22222222-2222-2222-2222-222222222222");
        when(categoryService.listCategories()).thenReturn(List.of(
                new CategoryResponse(childId, "Audio", rootId),
                new CategoryResponse(rootId, "Electronics", null)
        ));

        mockMvc.perform(get("/categories"))
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
                .andExpect(jsonPath("$").isArray())
                .andExpect(jsonPath("$.length()").value(2))
                .andExpect(jsonPath("$[0].id").value(childId.toString()))
                .andExpect(jsonPath("$[0].name").value("Audio"))
                .andExpect(jsonPath("$[0].parentId").value(rootId.toString()))
                .andExpect(jsonPath("$[1].id").value(rootId.toString()))
                .andExpect(jsonPath("$[1].name").value("Electronics"))
                .andExpect(jsonPath("$[1].parentId").isEmpty());

        verify(categoryService).listCategories();
    }
}
