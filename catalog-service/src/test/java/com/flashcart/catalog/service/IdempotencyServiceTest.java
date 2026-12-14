package com.flashcart.catalog.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.flashcart.catalog.api.dto.CategoryResponse;
import com.flashcart.catalog.api.error.CatalogException;
import com.flashcart.catalog.domain.IdempotencyKeyEntity;
import com.flashcart.catalog.domain.IdempotencyKeyId;
import com.flashcart.catalog.repository.IdempotencyKeyRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.HttpStatus;

import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class IdempotencyServiceTest {

    @Mock
    private IdempotencyKeyRepository repository;

    private ObjectMapper objectMapper;
    private IdempotencyService idempotencyService;

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
        idempotencyService = new IdempotencyService(repository, objectMapper);
    }

    @Test
    void executeRejectsMissingBlankAndMalformedKeys() {
        assertThatThrownBy(() -> idempotencyService.execute(
                null, "POST", "OP", null, Map.of("a", 1), null, String.class,
                () -> new IdempotencyResult<>(201, null, "ok", false)
        ))
                .isInstanceOf(CatalogException.class)
                .extracting("status", "errorCode")
                .containsExactly(HttpStatus.BAD_REQUEST, "MISSING_IDEMPOTENCY_KEY");

        assertThatThrownBy(() -> idempotencyService.execute(
                "   ", "POST", "OP", null, Map.of("a", 1), null, String.class,
                () -> new IdempotencyResult<>(201, null, "ok", false)
        ))
                .isInstanceOf(CatalogException.class)
                .extracting("status", "errorCode")
                .containsExactly(HttpStatus.BAD_REQUEST, "MISSING_IDEMPOTENCY_KEY");

        assertThatThrownBy(() -> idempotencyService.execute(
                "bad key with spaces", "POST", "OP", null, Map.of("a", 1), null, String.class,
                () -> new IdempotencyResult<>(201, null, "ok", false)
        ))
                .isInstanceOf(CatalogException.class)
                .extracting("status", "errorCode")
                .containsExactly(HttpStatus.BAD_REQUEST, "INVALID_IDEMPOTENCY_KEY");

        assertThatThrownBy(() -> idempotencyService.execute(
                "k".repeat(129), "POST", "OP", null, Map.of("a", 1), null, String.class,
                () -> new IdempotencyResult<>(201, null, "ok", false)
        ))
                .isInstanceOf(CatalogException.class)
                .extracting("status", "errorCode")
                .containsExactly(HttpStatus.BAD_REQUEST, "INVALID_IDEMPOTENCY_KEY");

        verifyNoInteractions(repository);
    }

    @Test
    void executeTrimsValidKeyClaimsExecutesAndMarksCompleted() {
        UUID id = UUID.randomUUID();
        CategoryResponse body = new CategoryResponse(id, "Tech", null);
        when(repository.tryClaim(eq("valid-key"), eq("CREATE_CATEGORY"), anyString())).thenReturn(1);

        IdempotencyResult<CategoryResponse> result = idempotencyService.execute(
                "  valid-key  ",
                "POST",
                "CREATE_CATEGORY",
                null,
                Map.of("name", "Tech"),
                null,
                CategoryResponse.class,
                () -> new IdempotencyResult<>(201, "/categories/" + id, body, false)
        );

        assertThat(result.status()).isEqualTo(201);
        assertThat(result.location()).isEqualTo("/categories/" + id);
        assertThat(result.body()).isEqualTo(body);
        assertThat(result.replayed()).isFalse();
        verify(repository).markCompleted(eq("valid-key"), eq("CREATE_CATEGORY"), eq(201), eq("/categories/" + id), anyString());
    }

    @Test
    void executePropagatesActionFailureWithoutMarkingCompleted() {
        when(repository.tryClaim(eq("fail-key"), eq("CREATE_PRODUCT"), anyString())).thenReturn(1);

        assertThatThrownBy(() -> idempotencyService.execute(
                "fail-key",
                "POST",
                "CREATE_PRODUCT",
                null,
                Map.of("sku", "SKU-1"),
                null,
                String.class,
                () -> {
                    throw new CatalogException(HttpStatus.NOT_FOUND, "CATEGORY_NOT_FOUND", "missing");
                }
        ))
                .isInstanceOf(CatalogException.class)
                .extracting("status", "errorCode")
                .containsExactly(HttpStatus.NOT_FOUND, "CATEGORY_NOT_FOUND");

        verify(repository, never()).markCompleted(anyString(), anyString(), anyInt(), any(), any());
    }

    @Test
    void executeReplaysCompletedResponseAndSkipsAction() throws Exception {
        UUID id = UUID.randomUUID();
        CategoryResponse body = new CategoryResponse(id, "Tech", null);
        ArgumentCaptor<String> hashCaptor = ArgumentCaptor.forClass(String.class);
        when(repository.tryClaim(eq("replay-key"), eq("CREATE_CATEGORY"), hashCaptor.capture()))
                .thenReturn(1)
                .thenReturn(0);

        idempotencyService.execute(
                "replay-key",
                "POST",
                "CREATE_CATEGORY",
                null,
                Map.of("name", "Tech"),
                null,
                CategoryResponse.class,
                () -> new IdempotencyResult<>(201, "/categories/" + id, body, false)
        );

        IdempotencyKeyEntity existing = mock(IdempotencyKeyEntity.class);
        when(existing.getRequestHash()).thenReturn(hashCaptor.getValue());
        when(existing.getStatus()).thenReturn("COMPLETED");
        when(existing.getResponseStatus()).thenReturn(201);
        when(existing.getResponseLocation()).thenReturn("/categories/" + id);
        when(existing.getResponseBody()).thenReturn(objectMapper.writeValueAsString(body));
        when(repository.findById(new IdempotencyKeyId("replay-key", "CREATE_CATEGORY")))
                .thenReturn(Optional.of(existing));

        AtomicBoolean actionInvoked = new AtomicBoolean(false);
        IdempotencyResult<CategoryResponse> replayed = idempotencyService.execute(
                "replay-key",
                "POST",
                "CREATE_CATEGORY",
                null,
                Map.of("name", "Tech"),
                null,
                CategoryResponse.class,
                () -> {
                    actionInvoked.set(true);
                    return new IdempotencyResult<>(201, "/categories/" + id, body, false);
                }
        );

        assertThat(actionInvoked).isFalse();
        assertThat(replayed.replayed()).isTrue();
        assertThat(replayed.status()).isEqualTo(201);
        assertThat(replayed.location()).isEqualTo("/categories/" + id);
        assertThat(replayed.body()).isEqualTo(body);
    }

    @Test
    void executeReplaysBodyless204ForVoidResponse() {
        ArgumentCaptor<String> hashCaptor = ArgumentCaptor.forClass(String.class);
        when(repository.tryClaim(eq("del-key"), eq("DELETE_PRODUCT"), hashCaptor.capture()))
                .thenReturn(1)
                .thenReturn(0);

        idempotencyService.execute(
                "del-key", "DELETE", "DELETE_PRODUCT", "prod-1", null, null, Void.class,
                () -> new IdempotencyResult<>(204, null, null, false)
        );
        verify(repository).markCompleted(eq("del-key"), eq("DELETE_PRODUCT"), eq(204), isNull(), isNull());

        IdempotencyKeyEntity existing = mock(IdempotencyKeyEntity.class);
        when(existing.getRequestHash()).thenReturn(hashCaptor.getValue());
        when(existing.getStatus()).thenReturn("COMPLETED");
        when(existing.getResponseStatus()).thenReturn(204);
        when(existing.getResponseLocation()).thenReturn(null);
        when(existing.getResponseBody()).thenReturn(null);
        when(repository.findById(new IdempotencyKeyId("del-key", "DELETE_PRODUCT")))
                .thenReturn(Optional.of(existing));

        IdempotencyResult<Void> replayed = idempotencyService.execute(
                "del-key", "DELETE", "DELETE_PRODUCT", "prod-1", null, null, Void.class,
                () -> {
                    throw new AssertionError("Action must not run on replay");
                }
        );

        assertThat(replayed.replayed()).isTrue();
        assertThat(replayed.status()).isEqualTo(204);
        assertThat(replayed.location()).isNull();
        assertThat(replayed.body()).isNull();
    }

    @Test
    void executeThrows409OnHashMismatchInProgressOrMissingRow() {
        IdempotencyKeyEntity mismatch = mock(IdempotencyKeyEntity.class);
        when(mismatch.getRequestHash()).thenReturn("0".repeat(64));
        when(repository.tryClaim(eq("conflict-key"), eq("PUT_OP"), anyString())).thenReturn(0);
        when(repository.findById(new IdempotencyKeyId("conflict-key", "PUT_OP")))
                .thenReturn(Optional.of(mismatch));

        assertThatThrownBy(() -> idempotencyService.execute(
                "conflict-key", "PUT", "PUT_OP", "id-1", Map.of("price", 100), 1L, String.class,
                () -> new IdempotencyResult<>(200, null, "ok", false)
        ))
                .isInstanceOf(CatalogException.class)
                .extracting("status", "errorCode")
                .containsExactly(HttpStatus.CONFLICT, "IDEMPOTENCY_CONFLICT");

        ArgumentCaptor<String> inProgressHash = ArgumentCaptor.forClass(String.class);
        when(repository.tryClaim(eq("busy-key"), eq("PUT_OP"), inProgressHash.capture())).thenReturn(0);
        when(repository.findById(new IdempotencyKeyId("busy-key", "PUT_OP"))).thenAnswer(inv -> {
            IdempotencyKeyEntity inProgress = mock(IdempotencyKeyEntity.class);
            when(inProgress.getRequestHash()).thenReturn(inProgressHash.getValue());
            when(inProgress.getStatus()).thenReturn("IN_PROGRESS");
            return Optional.of(inProgress);
        });

        assertThatThrownBy(() -> idempotencyService.execute(
                "busy-key", "PUT", "PUT_OP", "id-1", Map.of("price", 100), 1L, String.class,
                () -> new IdempotencyResult<>(200, null, "ok", false)
        ))
                .isInstanceOf(CatalogException.class)
                .extracting("status", "errorCode")
                .containsExactly(HttpStatus.CONFLICT, "IDEMPOTENCY_IN_PROGRESS");

        when(repository.tryClaim(eq("vanished-key"), eq("PUT_OP"), anyString())).thenReturn(0);
        when(repository.findById(new IdempotencyKeyId("vanished-key", "PUT_OP")))
                .thenReturn(Optional.empty());

        assertThatThrownBy(() -> idempotencyService.execute(
                "vanished-key", "PUT", "PUT_OP", "id-1", Map.of("price", 100), 1L, String.class,
                () -> new IdempotencyResult<>(200, null, "ok", false)
        ))
                .isInstanceOf(CatalogException.class)
                .extracting("status", "errorCode")
                .containsExactly(HttpStatus.CONFLICT, "IDEMPOTENCY_CONFLICT");
    }
}
