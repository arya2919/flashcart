package com.flashcart.search.api.controller;

import com.flashcart.search.api.error.SearchException;
import com.flashcart.search.config.SearchProperties;
import com.flashcart.search.reindex.ReindexJobStatus;
import com.flashcart.search.reindex.ReindexService;
import com.flashcart.search.reindex.ReindexState;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.UUID;

@RestController
@RequestMapping("/admin/reindex")
public class AdminReindexController {

    public static final String ADMIN_TOKEN_HEADER = "X-Admin-Token";

    private final ReindexService reindexService;
    private final SearchProperties properties;

    public AdminReindexController(ReindexService reindexService, SearchProperties properties) {
        this.reindexService = reindexService;
        this.properties = properties;
    }

    @PostMapping
    public ResponseEntity<ReindexJobStatus> triggerReindex(
            @RequestHeader(name = ADMIN_TOKEN_HEADER, required = false) String providedToken,
            @RequestHeader(name = "Idempotency-Key", required = false) String idempotencyKey
    ) {
        enforceFailClosedAdminToken(providedToken);
        ReindexJobStatus status = reindexService.startReindex(idempotencyKey);
        HttpStatus httpStatus = (status.state() == ReindexState.PENDING || status.state() == ReindexState.RUNNING)
                ? HttpStatus.ACCEPTED
                : HttpStatus.OK;
        return ResponseEntity.status(httpStatus)
                .location(URI.create("/admin/reindex/" + status.jobId()))
                .body(status);
    }

    @GetMapping("/{jobId}")
    public ResponseEntity<ReindexJobStatus> getJobStatus(
            @RequestHeader(name = ADMIN_TOKEN_HEADER, required = false) String providedToken,
            @PathVariable UUID jobId
    ) {
        enforceFailClosedAdminToken(providedToken);
        return ResponseEntity.ok(reindexService.getJobStatus(jobId));
    }

    @GetMapping("/latest")
    public ResponseEntity<ReindexJobStatus> getLatestJobStatus(
            @RequestHeader(name = ADMIN_TOKEN_HEADER, required = false) String providedToken
    ) {
        enforceFailClosedAdminToken(providedToken);
        return ResponseEntity.ok(reindexService.getLatestJobStatus());
    }

    private void enforceFailClosedAdminToken(String providedToken) {
        String expectedToken = properties.admin().token();
        if (expectedToken == null || expectedToken.isBlank()) {
            throw new SearchException(
                    HttpStatus.UNAUTHORIZED,
                    "UNAUTHORIZED",
                    "Admin reindex endpoint is disabled: SEARCH_ADMIN_TOKEN is not configured"
            );
        }
        if (providedToken == null || providedToken.isBlank()) {
            throw new SearchException(
                    HttpStatus.UNAUTHORIZED,
                    "UNAUTHORIZED",
                    "Missing required admin authentication token"
            );
        }
        byte[] expectedBytes = expectedToken.getBytes(StandardCharsets.UTF_8);
        byte[] providedBytes = providedToken.trim().getBytes(StandardCharsets.UTF_8);
        if (!MessageDigest.isEqual(expectedBytes, providedBytes)) {
            throw new SearchException(
                    HttpStatus.UNAUTHORIZED,
                    "UNAUTHORIZED",
                    "Invalid admin authentication token"
            );
        }
    }
}
