package io.pageview.agg;

import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class PostcodeCountersTest {

    @Test
    void cacheStaysBoundedAndOverflowReachesOther() {
        var counters = new PostcodeCounters(new UnregisteredMetricsGroup());
        for (int i = 0; i < 10_000; i++) {
            counters.counter("P" + i).inc();
        }
        assertThat(counters.size()).isEqualTo(PostcodeCounters.MAX_LABELS + 1);
        var other = counters.counter(PostcodeCounters.OTHER);
        assertThat(other.getCount()).isEqualTo(10_000 - PostcodeCounters.MAX_LABELS);
        counters.counter("P9999").inc();
        assertThat(other.getCount()).isEqualTo(10_000 - PostcodeCounters.MAX_LABELS + 1);
        assertThat(counters.counter("P0").getCount()).isEqualTo(1);
        assertThat(counters.size()).isEqualTo(PostcodeCounters.MAX_LABELS + 1);
    }
}
