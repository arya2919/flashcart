package com.flashcart.payment.gateway.sim;

import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.util.Arrays;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Deterministic runtime control bean for the simulated payment gateway.
 * Active ONLY under the {@code sim-gateway} Spring profile.
 */
@Component
@Profile("sim-gateway")
public class SimGatewayControl {

    private final SimGatewayProperties initialProperties;
    private final AtomicReference<SimOutcomeMode> defaultMode;
    private final AtomicInteger minLatencyMs;
    private final AtomicInteger maxLatencyMs;
    private final AtomicLong timeoutResponseDelayMs;
    private final ConcurrentHashMap<String, Queue<SimOutcomeMode>> keyScriptQueues = new ConcurrentHashMap<>();

    public SimGatewayControl(SimGatewayProperties properties) {
        this.initialProperties = properties;
        this.defaultMode = new AtomicReference<>(properties.defaultMode());
        this.minLatencyMs = new AtomicInteger(properties.minLatencyMs());
        this.maxLatencyMs = new AtomicInteger(properties.maxLatencyMs());
        this.timeoutResponseDelayMs = new AtomicLong(properties.timeoutResponseDelayMs());
    }

    public void programOutcomes(String idempotencyKey, SimOutcomeMode... modes) {
        Queue<SimOutcomeMode> queue = new ConcurrentLinkedQueue<>(Arrays.asList(modes));
        keyScriptQueues.put(idempotencyKey, queue);
    }

    public SimOutcomeMode nextModeForKey(String idempotencyKey) {
        Queue<SimOutcomeMode> queue = keyScriptQueues.get(idempotencyKey);
        if (queue != null) {
            SimOutcomeMode scripted = queue.poll();
            if (scripted != null) {
                return scripted;
            }
        }
        return defaultMode.get();
    }

    public void setDefaultMode(SimOutcomeMode mode) {
        defaultMode.set(mode != null ? mode : SimOutcomeMode.SUCCESS);
    }

    public void setLatencyRangeMs(int minMs, int maxMs) {
        int safeMin = Math.max(0, minMs);
        int safeMax = Math.max(safeMin, maxMs);
        minLatencyMs.set(safeMin);
        maxLatencyMs.set(safeMax);
    }

    public void setTimeoutResponseDelayMs(long delayMs) {
        timeoutResponseDelayMs.set(Math.max(0L, delayMs));
    }

    public long sampleLatencyMs() {
        int min = minLatencyMs.get();
        int max = maxLatencyMs.get();
        if (max <= 0) {
            return 0L;
        }
        if (min >= max) {
            return min;
        }
        return ThreadLocalRandom.current().nextInt(min, max + 1);
    }

    public long timeoutResponseDelayMs() {
        return timeoutResponseDelayMs.get();
    }

    public void reset() {
        keyScriptQueues.clear();
        defaultMode.set(initialProperties.defaultMode());
        minLatencyMs.set(initialProperties.minLatencyMs());
        maxLatencyMs.set(initialProperties.maxLatencyMs());
        timeoutResponseDelayMs.set(initialProperties.timeoutResponseDelayMs());
    }
}
