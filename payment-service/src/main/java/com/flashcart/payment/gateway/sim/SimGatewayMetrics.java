package com.flashcart.payment.gateway.sim;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

@Component
@Profile("sim-gateway")
public class SimGatewayMetrics {

    public static final String METRIC_HTTP_REQUESTS = "sim.gateway.http.requests";
    public static final String METRIC_FINANCIAL_OPERATIONS = "sim.gateway.financial.operations";

    private final MeterRegistry meterRegistry;

    public SimGatewayMetrics(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;
    }

    public void recordHttpRequest(String operation, String outcome) {
        Counter.builder(METRIC_HTTP_REQUESTS)
                .description("Total HTTP request attempts received by the simulated payment gateway")
                .tag("operation", operation)
                .tag("outcome", outcome)
                .register(meterRegistry)
                .increment();
    }

    public void recordFinancialOperation(String operation, String status) {
        Counter.builder(METRIC_FINANCIAL_OPERATIONS)
                .description("Total durable financial operations committed by the simulated payment gateway (excludes replays and pre-commit failures)")
                .tag("operation", operation)
                .tag("status", status)
                .register(meterRegistry)
                .increment();
    }
}
