package io.pageview.agg;

import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.MetricGroup;

import java.util.HashMap;
import java.util.Map;

/**
 * One {@code postcode_pageviews} counter per postcode, up to a label limit for Prometheus. Every later postcode
 * shares the {@code other} counter and is not remembered, so the cache never exceeds the limit plus one.
 */
final class PostcodeCounters {

    static final int MAX_LABELS = 1000;
    static final String OTHER = "other";

    private final MetricGroup metrics;
    private final Map<String, Counter> byLabel = new HashMap<>();

    PostcodeCounters(MetricGroup metrics) {
        this.metrics = metrics;
    }

    Counter counter(String postcode) {
        Counter c = byLabel.get(postcode);
        if (c != null) {
            return c;
        }
        String label = byLabel.size() < MAX_LABELS ? postcode : OTHER;
        return byLabel.computeIfAbsent(label, l -> metrics.addGroup("postcode", l).counter("pageviews"));
    }

    int size() {
        return byLabel.size();
    }
}
