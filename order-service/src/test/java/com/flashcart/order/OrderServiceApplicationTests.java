package com.flashcart.order;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@SpringBootTest(properties = {
        "flashcart.order.saga.enabled=false",
        "flashcart.order.saga.watchdog-enabled=false",
        "flashcart.outbox.relay.enabled=false",
        "flashcart.outbox.topic.auto-create=false"
})
@Testcontainers
class OrderServiceApplicationTests {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16.16-alpine");

    @Test
    void contextLoads() {
    }
}
