package com.flashcart.inventory.config;

import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Clock;

@Configuration
public class InventoryClockConfig {

    @Bean
    @ConditionalOnMissingBean
    public Clock inventoryClock() {
        return Clock.systemUTC();
    }
}
