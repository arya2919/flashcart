package com.flashcart.catalog.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.catalog.api.error.CatalogException;
import com.flashcart.catalog.domain.IdempotencyKeyEntity;
import com.flashcart.catalog.domain.IdempotencyKeyId;
import com.flashcart.catalog.repository.IdempotencyKeyRepository;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/**
 * Durable PostgreSQL-backed idempotency coordinator.
 *
 * <p>Retention policy: keys expire 24 hours after creation (enforced by the default
 * {@code expires_at} column in {@code V2__idempotency_key.sql} and indexed via
 * {@code idx_idempotency_key_expires_at} for future scheduled cleanup).
 *
 * <p>Must be invoked inside the caller's {@code @Transactional} boundary so the key claim,
 * business mutation, and stored response commit or roll back atomically.
 */
@Service
public class IdempotencyService {

    private static final Pattern VALID_KEY_PATTERN = Pattern.compile("^[\\x21-\\x7E]{1,128}$");

    private final IdempotencyKeyRepository repository;
    private final ObjectMapper objectMapper;

    public IdempotencyService(IdempotencyKeyRepository repository, ObjectMapper objectMapper) {
        this.repository = repository;
        this.objectMapper = objectMapper;
    }

    public <T> IdempotencyResult<T> execute(
            String rawKey,
            String httpMethod,
            String operation,
            String resourceId,
            Object canonicalPayload,
            Long expectedVersion,
            Class<T> responseType,
            Supplier<IdempotencyResult<T>> action
    ) {
        String key = validateKey(rawKey);
        String requestHash = computeRequestHash(httpMethod, operation, resourceId, canonicalPayload, expectedVersion);

        int claimed = repository.tryClaim(key, operation, requestHash);
        if (claimed == 1) {
            IdempotencyResult<T> result = action.get();
            String serializedBody = serializeBody(result.body());
            repository.markCompleted(key, operation, result.status(), result.location(), serializedBody);
            return new IdempotencyResult<>(result.status(), result.location(), result.body(), false);
        }

        IdempotencyKeyEntity existing = repository.findById(new IdempotencyKeyId(key, operation))
                .orElseThrow(() -> new CatalogException(
                        HttpStatus.CONFLICT,
                        "IDEMPOTENCY_CONFLICT",
                        "Concurrent idempotency conflict; please retry"
                ));

        if (!requestHash.equals(existing.getRequestHash())) {
            throw new CatalogException(
                    HttpStatus.CONFLICT,
                    "IDEMPOTENCY_CONFLICT",
                    "Idempotency-Key was already used with a different request payload"
            );
        }

        if (!"COMPLETED".equals(existing.getStatus())) {
            throw new CatalogException(
                    HttpStatus.CONFLICT,
                    "IDEMPOTENCY_IN_PROGRESS",
                    "A request with this Idempotency-Key is currently in progress"
            );
        }

        T replayedBody = deserializeBody(existing.getResponseBody(), responseType);
        return new IdempotencyResult<>(
                existing.getResponseStatus(),
                existing.getResponseLocation(),
                replayedBody,
                true
        );
    }

    private String validateKey(String rawKey) {
        if (rawKey == null || rawKey.isBlank()) {
            throw new CatalogException(
                    HttpStatus.BAD_REQUEST,
                    "MISSING_IDEMPOTENCY_KEY",
                    "Idempotency-Key header is required"
            );
        }
        String trimmed = rawKey.trim();
        if (!VALID_KEY_PATTERN.matcher(trimmed).matches()) {
            throw new CatalogException(
                    HttpStatus.BAD_REQUEST,
                    "INVALID_IDEMPOTENCY_KEY",
                    "Idempotency-Key must be 1-128 printable ASCII characters without whitespace"
            );
        }
        return trimmed;
    }

    private String computeRequestHash(
            String httpMethod,
            String operation,
            String resourceId,
            Object canonicalPayload,
            Long expectedVersion
    ) {
        Map<String, Object> fingerprint = new LinkedHashMap<>();
        fingerprint.put("method", httpMethod);
        fingerprint.put("operation", operation);
        fingerprint.put("resourceId", resourceId);
        fingerprint.put("expectedVersion", expectedVersion);
        fingerprint.put("payload", canonicalPayload);
        try {
            byte[] json = objectMapper.writeValueAsBytes(fingerprint);
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(json));
        } catch (JsonProcessingException | NoSuchAlgorithmException ex) {
            throw new IllegalStateException("Failed to compute idempotency request fingerprint", ex);
        }
    }

    private String serializeBody(Object body) {
        if (body == null) {
            return null;
        }
        try {
            return objectMapper.writeValueAsString(body);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize idempotency response body", ex);
        }
    }

    private <T> T deserializeBody(String json, Class<T> responseType) {
        if (json == null || responseType == Void.class) {
            return null;
        }
        try {
            return objectMapper.readValue(json, responseType);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to deserialize stored idempotency response", ex);
        }
    }
}
