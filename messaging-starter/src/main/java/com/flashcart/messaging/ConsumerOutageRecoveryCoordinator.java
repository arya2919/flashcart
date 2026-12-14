package com.flashcart.messaging;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.scheduling.annotation.Scheduled;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public class ConsumerOutageRecoveryCoordinator {

    private static final Logger log = LoggerFactory.getLogger(ConsumerOutageRecoveryCoordinator.class);

    private final ObjectProvider<KafkaListenerEndpointRegistry> listenerRegistryProvider;
    private final ObjectProvider<ConsumerHealthProbe> healthProbeProvider;
    private final MessagingMetrics metrics;
    private final Set<String> pausedListeners = ConcurrentHashMap.newKeySet();

    public ConsumerOutageRecoveryCoordinator(
            ObjectProvider<KafkaListenerEndpointRegistry> listenerRegistryProvider,
            ObjectProvider<ConsumerHealthProbe> healthProbeProvider,
            MessagingMetrics metrics
    ) {
        this.listenerRegistryProvider = listenerRegistryProvider;
        this.healthProbeProvider = healthProbeProvider;
        this.metrics = metrics;
    }

    public void pauseForOutage(String listenerId) {
        if (listenerId == null || listenerId.isBlank()) {
            log.warn("Cannot pause Kafka listener without explicit listenerId");
            return;
        }
        metrics.recordOutagePause(listenerId);
        KafkaListenerEndpointRegistry registry = listenerRegistryProvider.getIfAvailable();
        if (registry == null) {
            log.warn("KafkaListenerEndpointRegistry unavailable; cannot pause listenerId={}", listenerId);
            return;
        }
        MessageListenerContainer container = registry.getListenerContainer(listenerId);
        if (container == null) {
            log.warn("No Kafka listener container found for listenerId={}", listenerId);
            return;
        }
        pausedListeners.add(listenerId);
        if (!container.isPauseRequested()) {
            container.pause();
            log.error(
                    "Paused Kafka listener '{}' due to prolonged infrastructure outage; "
                            + "failed offset remains uncommitted and will retry automatically upon recovery",
                    listenerId
            );
        }
    }

    public boolean isPausedForOutage(String listenerId) {
        return listenerId != null && pausedListeners.contains(listenerId);
    }

    @Scheduled(fixedDelayString = "${flashcart.messaging.outage.probe-interval-ms:5000}")
    public void scheduledRecoveryProbe() {
        tryRecoverPausedListeners();
    }

    public void tryRecoverPausedListeners() {
        if (pausedListeners.isEmpty()) {
            return;
        }
        ConsumerHealthProbe probe = healthProbeProvider.getIfAvailable();
        if (probe != null) {
            if (!probe.isHealthy()) {
                log.debug("Downstream health probe unhealthy; keeping paused listeners={}", pausedListeners);
                return;
            }
            try {
                probe.prepareBeforeResume();
            } catch (Exception ex) {
                log.warn("Downstream health probe passed, but prepareBeforeResume failed: {}", ex.getMessage());
                return;
            }
        }

        KafkaListenerEndpointRegistry registry = listenerRegistryProvider.getIfAvailable();
        if (registry == null) {
            return;
        }

        for (String listenerId : Set.copyOf(pausedListeners)) {
            MessageListenerContainer container = registry.getListenerContainer(listenerId);
            if (container != null) {
                container.resume();
                log.info("Downstream dependency recovered; resumed Kafka listener '{}'", listenerId);
            }
            pausedListeners.remove(listenerId);
        }
    }
}
