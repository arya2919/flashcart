package com.flashcart.payment.config;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration
@EnableScheduling
@ConditionalOnProperty(
        name = "flashcart.payment.reconciliation.enabled",
        havingValue = "true",
        matchIfMissing = true
)
public class PaymentSchedulingConfig {
}
