package com.flashcart.payment.gateway.sim;

import com.flashcart.payment.gateway.sim.SimGatewayController.SimModeRequest;
import com.flashcart.payment.gateway.sim.SimGatewayController.SimModeResponse;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

class SimGatewayAdminControlUnitTest {

    @Test
    void failsClosedWhenAdminTokenUnconfigured() {
        SimGatewayProperties props = new SimGatewayProperties(SimOutcomeMode.SUCCESS, 0, 0, 1000L, "");
        SimGatewayControl control = new SimGatewayControl(props);
        SimGatewayController controller = new SimGatewayController(mock(SimGatewayService.class), control, props);

        assertThatThrownBy(() -> controller.setDefaultMode("any-token", new SimModeRequest(SimOutcomeMode.DECLINE)))
                .isInstanceOf(SimGatewayException.class)
                .satisfies(ex -> {
                    SimGatewayException sge = (SimGatewayException) ex;
                    assertThat(sge.getStatus()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
                    assertThat(sge.getErrorCode()).isEqualTo("SIM_ADMIN_AUTH_UNCONFIGURED");
                });
        assertThat(control.nextModeForKey("k1")).isEqualTo(SimOutcomeMode.SUCCESS);
    }

    @Test
    void rejectsInvalidTokenAndAppliesValidModeChange() {
        SimGatewayProperties props = new SimGatewayProperties(SimOutcomeMode.SUCCESS, 0, 0, 1000L, "sim-secret-123");
        SimGatewayControl control = new SimGatewayControl(props);
        SimGatewayController controller = new SimGatewayController(mock(SimGatewayService.class), control, props);

        assertThatThrownBy(() -> controller.setDefaultMode("wrong-token", new SimModeRequest(SimOutcomeMode.DECLINE)))
                .isInstanceOf(SimGatewayException.class)
                .satisfies(ex -> {
                    SimGatewayException sge = (SimGatewayException) ex;
                    assertThat(sge.getStatus()).isEqualTo(HttpStatus.UNAUTHORIZED);
                    assertThat(sge.getErrorCode()).isEqualTo("UNAUTHORIZED");
                });
        assertThat(control.nextModeForKey("k1")).isEqualTo(SimOutcomeMode.SUCCESS);

        ResponseEntity<SimModeResponse> declined = controller.setDefaultMode(
                "sim-secret-123", new SimModeRequest(SimOutcomeMode.DECLINE));
        assertThat(declined.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(declined.getBody()).isNotNull();
        assertThat(declined.getBody().mode()).isEqualTo(SimOutcomeMode.DECLINE);
        assertThat(control.nextModeForKey("k1")).isEqualTo(SimOutcomeMode.DECLINE);

        controller.setDefaultMode("sim-secret-123", new SimModeRequest(SimOutcomeMode.SUCCESS));
        assertThat(control.nextModeForKey("k1")).isEqualTo(SimOutcomeMode.SUCCESS);
    }
}
