package com.flashcart.catalog.api.controller;

import com.flashcart.catalog.api.dto.CreateProductRequest;
import com.flashcart.catalog.api.dto.PagedResponse;
import com.flashcart.catalog.api.dto.ProductResponse;
import com.flashcart.catalog.api.dto.UpdateProductRequest;
import com.flashcart.catalog.api.error.CatalogException;
import com.flashcart.catalog.api.error.GlobalExceptionHandler;
import com.flashcart.catalog.domain.ProductStatus;
import com.flashcart.catalog.service.IdempotencyResult;
import com.flashcart.catalog.service.ProductService;
import org.hibernate.exception.ConstraintViolationException;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(controllers = ProductController.class)
@Import(GlobalExceptionHandler.class)
class ProductControllerTest {

    private static final UUID PRODUCT_ID = UUID.fromString("11111111-1111-1111-1111-111111111111");
    private static final UUID CATEGORY_ID = UUID.fromString("22222222-2222-2222-2222-222222222222");
    private static final Instant CREATED_AT = Instant.parse("2026-01-15T10:00:00Z");
    private static final Instant UPDATED_AT = Instant.parse("2026-01-15T10:05:00Z");

    private final MockMvc mockMvc;

    @MockitoBean
    private ProductService productService;

    @Autowired
    ProductControllerTest(MockMvc mockMvc) {
        this.mockMvc = mockMvc;
    }

    @Test
    void getProductReturns200WithProductBody() throws Exception {
        ProductResponse response = sampleProduct(PRODUCT_ID, "SKU-100", 2999L, 0L);
        when(productService.getActiveProduct(PRODUCT_ID)).thenReturn(response);

        mockMvc.perform(get("/products/{id}", PRODUCT_ID))
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
                .andExpect(jsonPath("$.id").value(PRODUCT_ID.toString()))
                .andExpect(jsonPath("$.sku").value("SKU-100"))
                .andExpect(jsonPath("$.name").value("Mechanical Keyboard"))
                .andExpect(jsonPath("$.priceCents").value(2999))
                .andExpect(jsonPath("$.currency").value("USD"))
                .andExpect(jsonPath("$.categoryId").value(CATEGORY_ID.toString()))
                .andExpect(jsonPath("$.status").value("ACTIVE"))
                .andExpect(jsonPath("$.version").value(0));

        verify(productService).getActiveProduct(PRODUCT_ID);
    }

    @Test
    void getProductReturns400OnInvalidUuid() throws Exception {
        mockMvc.perform(get("/products/not-a-uuid"))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.errorCode").value("INVALID_PARAMETER"))
                .andExpect(jsonPath("$.instance").value("/products/not-a-uuid"));

        verifyNoInteractions(productService);
    }

    @Test
    void getProductReturns404WhenMissingOrInactive() throws Exception {
        when(productService.getActiveProduct(PRODUCT_ID)).thenThrow(
                new CatalogException(HttpStatus.NOT_FOUND, "PRODUCT_NOT_FOUND", "Active product not found: " + PRODUCT_ID)
        );

        mockMvc.perform(get("/products/{id}", PRODUCT_ID))
                .andExpect(status().isNotFound())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.errorCode").value("PRODUCT_NOT_FOUND"));
    }

    @Test
    void listProductsUsesDefaultPaginationAndReturnsPagedResponse() throws Exception {
        PagedResponse<ProductResponse> page = new PagedResponse<>(
                List.of(sampleProduct(PRODUCT_ID, "SKU-100", 2999L, 0L)),
                0,
                20,
                1L,
                1,
                false,
                false
        );
        when(productService.listActiveProducts(null, 0, 20, null)).thenReturn(page);

        mockMvc.perform(get("/products"))
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
                .andExpect(jsonPath("$.items.length()").value(1))
                .andExpect(jsonPath("$.items[0].id").value(PRODUCT_ID.toString()))
                .andExpect(jsonPath("$.page").value(0))
                .andExpect(jsonPath("$.size").value(20))
                .andExpect(jsonPath("$.totalElements").value(1))
                .andExpect(jsonPath("$.totalPages").value(1))
                .andExpect(jsonPath("$.hasNext").value(false))
                .andExpect(jsonPath("$.hasPrevious").value(false));

        verify(productService).listActiveProducts(null, 0, 20, null);
    }

    @Test
    void listProductsForwardsCategoryFilterPaginationAndSort() throws Exception {
        PagedResponse<ProductResponse> page = new PagedResponse<>(
                List.of(sampleProduct(PRODUCT_ID, "SKU-200", 4500L, 1L)),
                1,
                10,
                15L,
                2,
                false,
                true
        );
        when(productService.listActiveProducts(CATEGORY_ID, 1, 10, "priceCents,asc")).thenReturn(page);

        mockMvc.perform(get("/products")
                        .param("categoryId", CATEGORY_ID.toString())
                        .param("page", "1")
                        .param("size", "10")
                        .param("sort", "priceCents,asc"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items[0].sku").value("SKU-200"))
                .andExpect(jsonPath("$.page").value(1))
                .andExpect(jsonPath("$.size").value(10))
                .andExpect(jsonPath("$.totalElements").value(15))
                .andExpect(jsonPath("$.hasPrevious").value(true));

        verify(productService).listActiveProducts(CATEGORY_ID, 1, 10, "priceCents,asc");
    }

    @Test
    void listProductsReturns400OnInvalidCategoryIdUuid() throws Exception {
        mockMvc.perform(get("/products").param("categoryId", "invalid-uuid"))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.errorCode").value("INVALID_PARAMETER"));

        verifyNoInteractions(productService);
    }

    @Test
    void listProductsReturns400WhenServiceRejectsPaginationOrSort() throws Exception {
        when(productService.listActiveProducts(null, -1, 20, "unknown,asc")).thenThrow(
                new CatalogException(HttpStatus.BAD_REQUEST, "INVALID_PARAMETER", "page must be >= 0")
        );

        mockMvc.perform(get("/products")
                        .param("page", "-1")
                        .param("sort", "unknown,asc"))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.errorCode").value("INVALID_PARAMETER"));
    }

    @Test
    void createProductReturns201WithLocationAndBody() throws Exception {
        CreateProductRequest expectedRequest = new CreateProductRequest(
                "SKU-100", "Mechanical Keyboard", "Tactile switches", 2999L, "USD", CATEGORY_ID
        );
        ProductResponse response = sampleProduct(PRODUCT_ID, "SKU-100", 2999L, 0L);
        when(productService.createProduct("prod-key-1", expectedRequest))
                .thenReturn(new IdempotencyResult<>(201, "/products/" + PRODUCT_ID, response, false));

        mockMvc.perform(post("/products")
                        .header("Idempotency-Key", "prod-key-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "sku": "SKU-100",
                                  "name": "Mechanical Keyboard",
                                  "description": "Tactile switches",
                                  "priceCents": 2999,
                                  "currency": "USD",
                                  "categoryId": "22222222-2222-2222-2222-222222222222"
                                }
                                """))
                .andExpect(status().isCreated())
                .andExpect(header().string(HttpHeaders.LOCATION, "/products/" + PRODUCT_ID))
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
                .andExpect(jsonPath("$.id").value(PRODUCT_ID.toString()))
                .andExpect(jsonPath("$.sku").value("SKU-100"))
                .andExpect(jsonPath("$.version").value(0));

        verify(productService).createProduct("prod-key-1", expectedRequest);
    }

    @Test
    void createProductReplaysStoredStatusLocationAndBody() throws Exception {
        ProductResponse response = sampleProduct(PRODUCT_ID, "SKU-100", 2999L, 0L);
        when(productService.createProduct(eq("prod-key-replay"), any(CreateProductRequest.class)))
                .thenReturn(new IdempotencyResult<>(201, "/products/" + PRODUCT_ID, response, true));

        mockMvc.perform(post("/products")
                        .header("Idempotency-Key", "prod-key-replay")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "sku": "SKU-100",
                                  "name": "Mechanical Keyboard",
                                  "description": "Tactile switches",
                                  "priceCents": 2999,
                                  "currency": "USD",
                                  "categoryId": "22222222-2222-2222-2222-222222222222"
                                }
                                """))
                .andExpect(status().isCreated())
                .andExpect(header().string(HttpHeaders.LOCATION, "/products/" + PRODUCT_ID))
                .andExpect(jsonPath("$.id").value(PRODUCT_ID.toString()));
    }

    @Test
    void createProductReturns400WhenIdempotencyKeyMissing() throws Exception {
        mockMvc.perform(post("/products")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "sku": "SKU-100",
                                  "name": "Mechanical Keyboard",
                                  "priceCents": 2999,
                                  "currency": "USD",
                                  "categoryId": "22222222-2222-2222-2222-222222222222"
                                }
                                """))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.errorCode").value("MISSING_IDEMPOTENCY_KEY"));

        verifyNoInteractions(productService);
    }

    @Test
    void createProductReturns400WhenValidationFails() throws Exception {
        mockMvc.perform(post("/products")
                        .header("Idempotency-Key", "prod-key-invalid")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "sku": " ",
                                  "name": "",
                                  "priceCents": -10,
                                  "currency": "",
                                  "categoryId": null
                                }
                                """))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.errorCode").value("VALIDATION_ERROR"))
                .andExpect(jsonPath("$.errors.sku").value("SKU must not be blank"))
                .andExpect(jsonPath("$.errors.priceCents").value("Price in cents must be non-negative"))
                .andExpect(jsonPath("$.errors.categoryId").value("Category ID is required"));

        verifyNoInteractions(productService);
    }

    @Test
    void createProductReturns400OnMalformedJson() throws Exception {
        mockMvc.perform(post("/products")
                        .header("Idempotency-Key", "prod-key-malformed")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{ \"sku\": \"SKU-100\", "))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.errorCode").value("INVALID_PARAMETER"));

        verifyNoInteractions(productService);
    }

    @Test
    void createProductReturns404WhenCategoryMissing() throws Exception {
        when(productService.createProduct(eq("prod-key-no-cat"), any(CreateProductRequest.class)))
                .thenThrow(new CatalogException(HttpStatus.NOT_FOUND, "CATEGORY_NOT_FOUND", "Category not found: " + CATEGORY_ID));

        mockMvc.perform(post("/products")
                        .header("Idempotency-Key", "prod-key-no-cat")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "sku": "SKU-100",
                                  "name": "Mechanical Keyboard",
                                  "priceCents": 2999,
                                  "currency": "USD",
                                  "categoryId": "22222222-2222-2222-2222-222222222222"
                                }
                                """))
                .andExpect(status().isNotFound())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.errorCode").value("CATEGORY_NOT_FOUND"));
    }

    @Test
    void createProductReturns409OnDuplicateSkuConstraint() throws Exception {
        ConstraintViolationException cve = new ConstraintViolationException(
                "duplicate key value violates unique constraint",
                new SQLException("duplicate key"),
                "uq_product_sku"
        );
        when(productService.createProduct(eq("prod-key-dup-sku"), any(CreateProductRequest.class)))
                .thenThrow(new DataIntegrityViolationException("duplicate sku", cve));

        mockMvc.perform(post("/products")
                        .header("Idempotency-Key", "prod-key-dup-sku")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "sku": "SKU-100",
                                  "name": "Mechanical Keyboard",
                                  "priceCents": 2999,
                                  "currency": "USD",
                                  "categoryId": "22222222-2222-2222-2222-222222222222"
                                }
                                """))
                .andExpect(status().isConflict())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.errorCode").value("DUPLICATE_SKU"));
    }

    @Test
    void createProductReturns409OnIdempotencyConflict() throws Exception {
        when(productService.createProduct(eq("prod-key-conflict"), any(CreateProductRequest.class)))
                .thenThrow(new CatalogException(
                        HttpStatus.CONFLICT,
                        "IDEMPOTENCY_CONFLICT",
                        "Idempotency-Key was already used with a different request payload"
                ));

        mockMvc.perform(post("/products")
                        .header("Idempotency-Key", "prod-key-conflict")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "sku": "SKU-100",
                                  "name": "Mechanical Keyboard",
                                  "priceCents": 2999,
                                  "currency": "USD",
                                  "categoryId": "22222222-2222-2222-2222-222222222222"
                                }
                                """))
                .andExpect(status().isConflict())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.errorCode").value("IDEMPOTENCY_CONFLICT"));
    }

    @Test
    void updateProductReturns200WithIncrementedVersion() throws Exception {
        UpdateProductRequest expectedRequest = new UpdateProductRequest(
                "SKU-100", "Mechanical Keyboard", "Updated switches", 3499L, "USD", CATEGORY_ID, 0L
        );
        ProductResponse response = sampleProduct(PRODUCT_ID, "SKU-100", 3499L, 1L);
        when(productService.updateProduct("upd-key-1", PRODUCT_ID, expectedRequest))
                .thenReturn(new IdempotencyResult<>(200, null, response, false));

        mockMvc.perform(put("/products/{id}", PRODUCT_ID)
                        .header("Idempotency-Key", "upd-key-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "sku": "SKU-100",
                                  "name": "Mechanical Keyboard",
                                  "description": "Updated switches",
                                  "priceCents": 3499,
                                  "currency": "USD",
                                  "categoryId": "22222222-2222-2222-2222-222222222222",
                                  "version": 0
                                }
                                """))
                .andExpect(status().isOk())
                .andExpect(header().doesNotExist(HttpHeaders.LOCATION))
                .andExpect(jsonPath("$.id").value(PRODUCT_ID.toString()))
                .andExpect(jsonPath("$.priceCents").value(3499))
                .andExpect(jsonPath("$.version").value(1));

        verify(productService).updateProduct("upd-key-1", PRODUCT_ID, expectedRequest);
    }

    @Test
    void updateProductReplaysStoredResponse() throws Exception {
        ProductResponse response = sampleProduct(PRODUCT_ID, "SKU-100", 3499L, 1L);
        when(productService.updateProduct(eq("upd-key-replay"), eq(PRODUCT_ID), any(UpdateProductRequest.class)))
                .thenReturn(new IdempotencyResult<>(200, null, response, true));

        mockMvc.perform(put("/products/{id}", PRODUCT_ID)
                        .header("Idempotency-Key", "upd-key-replay")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "sku": "SKU-100",
                                  "name": "Mechanical Keyboard",
                                  "priceCents": 3499,
                                  "currency": "USD",
                                  "categoryId": "22222222-2222-2222-2222-222222222222",
                                  "version": 0
                                }
                                """))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.version").value(1));
    }

    @Test
    void updateProductReturns400WhenIdempotencyKeyOrVersionMissing() throws Exception {
        mockMvc.perform(put("/products/{id}", PRODUCT_ID)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "sku": "SKU-100",
                                  "name": "Mechanical Keyboard",
                                  "priceCents": 3499,
                                  "currency": "USD",
                                  "categoryId": "22222222-2222-2222-2222-222222222222",
                                  "version": 0
                                }
                                """))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("MISSING_IDEMPOTENCY_KEY"));

        mockMvc.perform(put("/products/{id}", PRODUCT_ID)
                        .header("Idempotency-Key", "upd-key-no-ver")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "sku": "SKU-100",
                                  "name": "Mechanical Keyboard",
                                  "priceCents": 3499,
                                  "currency": "USD",
                                  "categoryId": "22222222-2222-2222-2222-222222222222"
                                }
                                """))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("VALIDATION_ERROR"))
                .andExpect(jsonPath("$.errors.version").value("Expected version is required"));

        verifyNoInteractions(productService);
    }

    @Test
    void updateProductReturns409OnOptimisticLockFailure() throws Exception {
        when(productService.updateProduct(eq("upd-key-lock"), eq(PRODUCT_ID), any(UpdateProductRequest.class)))
                .thenThrow(new ObjectOptimisticLockingFailureException("ProductEntity", PRODUCT_ID));

        mockMvc.perform(put("/products/{id}", PRODUCT_ID)
                        .header("Idempotency-Key", "upd-key-lock")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "sku": "SKU-100",
                                  "name": "Mechanical Keyboard",
                                  "priceCents": 3499,
                                  "currency": "USD",
                                  "categoryId": "22222222-2222-2222-2222-222222222222",
                                  "version": 0
                                }
                                """))
                .andExpect(status().isConflict())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.errorCode").value("OPTIMISTIC_LOCK_CONFLICT"));
    }

    @Test
    void deleteProductReturnsBodyless204ForFreshAndReplayedCalls() throws Exception {
        when(productService.softDeleteProduct("del-key-1", PRODUCT_ID))
                .thenReturn(new IdempotencyResult<>(204, null, null, false));
        when(productService.softDeleteProduct("del-key-replay", PRODUCT_ID))
                .thenReturn(new IdempotencyResult<>(204, null, null, true));

        mockMvc.perform(delete("/products/{id}", PRODUCT_ID)
                        .header("Idempotency-Key", "del-key-1"))
                .andExpect(status().isNoContent())
                .andExpect(content().string(""));

        mockMvc.perform(delete("/products/{id}", PRODUCT_ID)
                        .header("Idempotency-Key", "del-key-replay"))
                .andExpect(status().isNoContent())
                .andExpect(content().string(""));

        verify(productService).softDeleteProduct("del-key-1", PRODUCT_ID);
        verify(productService).softDeleteProduct("del-key-replay", PRODUCT_ID);
    }

    @Test
    void deleteProductReturns400OnMissingHeaderOrInvalidUuid() throws Exception {
        mockMvc.perform(delete("/products/{id}", PRODUCT_ID))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("MISSING_IDEMPOTENCY_KEY"));

        mockMvc.perform(delete("/products/not-a-uuid")
                        .header("Idempotency-Key", "del-key-bad-id"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("INVALID_PARAMETER"));

        verifyNoInteractions(productService);
    }

    @Test
    void deleteProductReturns404WhenProductNotFound() throws Exception {
        when(productService.softDeleteProduct("del-key-404", PRODUCT_ID))
                .thenThrow(new CatalogException(HttpStatus.NOT_FOUND, "PRODUCT_NOT_FOUND", "Product not found: " + PRODUCT_ID));

        mockMvc.perform(delete("/products/{id}", PRODUCT_ID)
                        .header("Idempotency-Key", "del-key-404"))
                .andExpect(status().isNotFound())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.errorCode").value("PRODUCT_NOT_FOUND"));
    }

    @Test
    void frameworkHttpErrorsReturn4xxInsteadOf500() throws Exception {
        mockMvc.perform(patch("/products/{id}", PRODUCT_ID))
                .andExpect(status().isMethodNotAllowed())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.errorCode").value("METHOD_NOT_ALLOWED"));

        mockMvc.perform(post("/products")
                        .header("Idempotency-Key", "prod-key-media")
                        .contentType(MediaType.TEXT_PLAIN)
                        .content("plain text"))
                .andExpect(status().isUnsupportedMediaType())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.errorCode").value("UNSUPPORTED_MEDIA_TYPE"));

        verifyNoInteractions(productService);
    }

    private ProductResponse sampleProduct(UUID id, String sku, long priceCents, long version) {
        return new ProductResponse(
                id,
                sku,
                "Mechanical Keyboard",
                "Tactile switches",
                priceCents,
                "USD",
                CATEGORY_ID,
                ProductStatus.ACTIVE,
                version,
                CREATED_AT,
                UPDATED_AT
        );
    }
}
