package com.flashcart.search.metrics;

import com.flashcart.search.api.dto.SearchSort;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

@Component
public class SearchQueryMetrics {

    public static final String METRIC_QUERY_DURATION = "search.query.duration";
    public static final String METRIC_QUERY_REQUESTS = "search.query.requests";

    private final MeterRegistry meterRegistry;

    public SearchQueryMetrics(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;
    }

    public void recordQuery(SearchSort sort, boolean hasQuery, String outcome, long durationNanos) {
        String sortTag = sort != null ? sort.metricTag() : SearchSort.RELEVANCE.metricTag();
        String hasQueryTag = Boolean.toString(hasQuery);

        Timer.builder(METRIC_QUERY_DURATION)
                .description("Duration of Elasticsearch product search queries")
                .tag("sort", sortTag)
                .tag("hasQuery", hasQueryTag)
                .tag("outcome", outcome)
                .register(meterRegistry)
                .record(Math.max(0L, durationNanos), TimeUnit.NANOSECONDS);

        Counter.builder(METRIC_QUERY_REQUESTS)
                .description("Total product search queries executed")
                .tag("sort", sortTag)
                .tag("hasQuery", hasQueryTag)
                .tag("outcome", outcome)
                .register(meterRegistry)
                .increment();
    }
}
