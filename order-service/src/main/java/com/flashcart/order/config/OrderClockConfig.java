package com.flashcart.order.config;

import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Clock;

@Configuration
public class OrderClockConfig {

    @Bean
    @ConditionalOnMissingBean
    public Clock orderClock() {
        return Clock.systemUTC();
    }
}
