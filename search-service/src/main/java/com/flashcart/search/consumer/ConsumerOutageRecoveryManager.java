package com.flashcart.search.consumer;

import com.flashcart.messaging.ConsumerOutageRecoveryCoordinator;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class ConsumerOutageRecoveryManager {

    private final ConsumerOutageRecoveryCoordinator coordinator;

    public ConsumerOutageRecoveryManager(ConsumerOutageRecoveryCoordinator coordinator) {
        this.coordinator = coordinator;
    }

    public void pauseForOutage(String listenerId) {
        coordinator.pauseForOutage(listenerId);
    }

    public boolean isPausedForOutage(String listenerId) {
        return coordinator.isPausedForOutage(listenerId);
    }

    @Scheduled(fixedDelayString = "${flashcart.search.kafka.recovery.probe-interval-ms:5000}")
    public void scheduledRecoveryProbe() {
        tryRecoverPausedListeners();
    }

    public void tryRecoverPausedListeners() {
        coordinator.tryRecoverPausedListeners();
    }
}
