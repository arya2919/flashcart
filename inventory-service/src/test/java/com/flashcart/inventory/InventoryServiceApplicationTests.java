package com.flashcart.inventory;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@SpringBootTest(properties = {
        "flashcart.inventory.saga.enabled=false",
        "flashcart.inventory.expiry.enabled=false",
        "flashcart.outbox.relay.enabled=false",
        "flashcart.outbox.topic.auto-create=false"
})
@Testcontainers
class InventoryServiceApplicationTests {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16.16-alpine");

    @Test
    void contextLoads() {
    }
}
