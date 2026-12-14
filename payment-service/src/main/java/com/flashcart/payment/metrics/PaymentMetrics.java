package com.flashcart.payment.metrics;

import com.flashcart.payment.repository.PaymentJdbcRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Component;

@Component
public class PaymentMetrics {

    private static final Logger log = LoggerFactory.getLogger(PaymentMetrics.class);

    public static final String METRIC_CHARGES = "payment.charges";
    public static final String METRIC_DUPLICATE_PREVENTED = "payment.duplicate.prevented";
    public static final String METRIC_RECONCILIATION_OUTCOMES = "payment.reconciliation.outcomes";
    public static final String METRIC_UNKNOWN_PENDING = "payment.unknown.pending";

    private final MeterRegistry meterRegistry;
    private final PaymentJdbcRepository repository;
    private final Counter duplicatePreventedCounter;

    public PaymentMetrics(MeterRegistry meterRegistry, PaymentJdbcRepository repository) {
        this.meterRegistry = meterRegistry;
        this.repository = repository;
        this.duplicatePreventedCounter = Counter.builder(METRIC_DUPLICATE_PREVENTED)
                .description("Duplicate payment or refund requests safely intercepted without calling the gateway")
                .register(meterRegistry);

        Gauge.builder(METRIC_UNKNOWN_PENDING, this, PaymentMetrics::countPendingUnknown)
                .description("Current count of payments in UNKNOWN status awaiting reconciliation")
                .register(meterRegistry);
    }

    public void recordChargeResult(String result) {
        Counter.builder(METRIC_CHARGES)
                .description("Total payment charge outcomes by result")
                .tag("result", result)
                .register(meterRegistry)
                .increment();
    }

    public void recordDuplicatePrevented() {
        duplicatePreventedCounter.increment();
    }

    public void recordReconciliationOutcome(String type, String outcome) {
        Counter.builder(METRIC_RECONCILIATION_OUTCOMES)
                .description("Payment and refund reconciliation outcomes")
                .tag("type", type)
                .tag("outcome", outcome)
                .register(meterRegistry)
                .increment();
    }

    private double countPendingUnknown() {
        try {
            return repository.countUnknownPayments();
        } catch (DataAccessException ex) {
            log.warn("Failed to query pending UNKNOWN payment count for metrics", ex);
            return Double.NaN;
        }
    }
}
