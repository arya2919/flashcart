package com.flashcart.messaging;

@FunctionalInterface
public interface ConsumerHealthProbe {

    boolean isHealthy();

    default void prepareBeforeResume() throws Exception {
        // Optional hook for service-specific readiness (e.g., Elasticsearch index/alias bootstrap)
    }
}
