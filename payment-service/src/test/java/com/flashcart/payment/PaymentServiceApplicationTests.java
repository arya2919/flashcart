package com.flashcart.payment;

import com.flashcart.payment.gateway.sim.SimGatewayControl;
import com.flashcart.payment.gateway.sim.SimGatewayController;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.ApplicationContext;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(properties = {
        "flashcart.payment.saga.enabled=false",
        "flashcart.outbox.relay.enabled=false",
        "flashcart.outbox.topic.auto-create=false",
        "flashcart.payment.reconciliation.enabled=false"
})
@Testcontainers
class PaymentServiceApplicationTests {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16.16-alpine");

    @Autowired
    private ApplicationContext context;

    @Test
    void contextLoadsWithoutSimulatedGatewayBeansInDefaultProfile() {
        assertThat(context.getBeansOfType(SimGatewayController.class)).isEmpty();
        assertThat(context.getBeansOfType(SimGatewayControl.class)).isEmpty();
    }
}
