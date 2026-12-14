package com.flashcart.payment.config;

import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Clock;

@Configuration
public class PaymentClockConfig {

    @Bean
    @ConditionalOnMissingBean
    public Clock paymentClock() {
        return Clock.systemUTC();
    }
}
