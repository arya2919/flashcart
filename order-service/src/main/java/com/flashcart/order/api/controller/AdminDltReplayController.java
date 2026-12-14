package com.flashcart.order.api.controller;

import com.flashcart.order.api.error.OrderException;
import com.flashcart.order.dlt.DltReplayDtos.DltReplayJobResponse;
import com.flashcart.order.dlt.DltReplayDtos.DltReplayRequest;
import com.flashcart.order.dlt.DltReplayProperties;
import com.flashcart.order.dlt.DltReplayService;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/admin/dlt")
public class AdminDltReplayController {

    private final DltReplayService replayService;
    private final DltReplayProperties properties;

    public AdminDltReplayController(DltReplayService replayService, DltReplayProperties properties) {
        this.replayService = replayService;
        this.properties = properties;
    }

    @PostMapping("/replay")
    public ResponseEntity<DltReplayJobResponse> replay(
            @RequestHeader(value = "X-Admin-Token", required = false) String providedToken,
            @RequestHeader(value = "X-Admin-Actor", required = false) String actor,
            @RequestBody DltReplayRequest request
    ) {
        verifyAdminToken(providedToken);
        DltReplayJobResponse response = replayService.replay(request, actor);
        return ResponseEntity.ok(response);
    }

    @GetMapping("/replays")
    public ResponseEntity<List<DltReplayJobResponse>> listReplays(
            @RequestHeader(value = "X-Admin-Token", required = false) String providedToken,
            @RequestParam(value = "limit", defaultValue = "20") int limit
    ) {
        verifyAdminToken(providedToken);
        return ResponseEntity.ok(replayService.findRecentJobs(limit));
    }

    @GetMapping("/replays/{jobId}")
    public ResponseEntity<DltReplayJobResponse> getReplay(
            @RequestHeader(value = "X-Admin-Token", required = false) String providedToken,
            @PathVariable UUID jobId
    ) {
        verifyAdminToken(providedToken);
        DltReplayJobResponse job = replayService.findJob(jobId)
                .orElseThrow(() -> new OrderException(
                        HttpStatus.NOT_FOUND,
                        "REPLAY_JOB_NOT_FOUND",
                        "Replay job not found: " + jobId
                ));
        return ResponseEntity.ok(job);
    }

    private void verifyAdminToken(String providedToken) {
        String configuredToken = properties.admin().token();
        if (configuredToken == null || configuredToken.isBlank()) {
            throw new OrderException(
                    HttpStatus.SERVICE_UNAVAILABLE,
                    "ADMIN_AUTH_UNCONFIGURED",
                    "ORDER_ADMIN_TOKEN is not configured; admin DLT replay endpoint is fail-closed"
            );
        }
        if (providedToken == null || !MessageDigest.isEqual(
                configuredToken.getBytes(StandardCharsets.UTF_8),
                providedToken.getBytes(StandardCharsets.UTF_8)
        )) {
            throw new OrderException(
                    HttpStatus.UNAUTHORIZED,
                    "UNAUTHORIZED",
                    "Missing or invalid X-Admin-Token"
            );
        }
    }
}
