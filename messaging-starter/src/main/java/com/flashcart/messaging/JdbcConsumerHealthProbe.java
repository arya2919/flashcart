package com.flashcart.messaging;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;

public class JdbcConsumerHealthProbe implements ConsumerHealthProbe {

    private static final Logger log = LoggerFactory.getLogger(JdbcConsumerHealthProbe.class);

    private final JdbcTemplate jdbcTemplate;

    public JdbcConsumerHealthProbe(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Override
    public boolean isHealthy() {
        try {
            Integer result = jdbcTemplate.queryForObject("SELECT 1", Integer.class);
            return result != null && result == 1;
        } catch (RuntimeException ex) {
            log.debug("JDBC consumer health probe failed: {}", ex.getMessage());
            return false;
        }
    }
}
