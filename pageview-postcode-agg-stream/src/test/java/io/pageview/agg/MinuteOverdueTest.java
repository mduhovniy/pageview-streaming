package io.pageview.agg;

import io.pageview.common.flink.Envelopes;
import io.pageview.common.flink.PageviewEnvelope;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class MinuteOverdueTest {

    private static final long M = Instant.parse("2026-12-12T10:04:00Z").toEpochMilli();
    private static final long IDLE = 30_000;
    private static final long NO_IDLENESS = 0;

    @Test
    void aHealthyThreeMinuteGraceStaysNearZero() {
        long grace = 180_000;
        var overdue = new MinuteOverdue(grace, IDLE);
        long worst = 0;
        for (long t = M; t < M + 900_000; t += 200) {
            if (t % 1_000 == 0) {
                overdue.visit(t, t + 50);
            }
            overdue.watermark(t - grace - 1); // the source emits every 200 ms, trailing event time by grace
            worst = Math.max(worst, overdue.millis(t + 199));
        }
        assertThat(worst).isLessThanOrEqualTo(200);
    }

    @Test
    void resumingAfterAQuietHourIsNotOverdue() {
        var overdue = new MinuteOverdue(5_000, IDLE);
        overdue.watermark(M + 25_000 - 1);
        overdue.visit(M + 30_000, M + 30_000); // 10:04:30, then the stream goes quiet with 10:04 open
        assertThat(overdue.millis(M + 600_000)).isZero(); // idle
        long resume = M + 3_600_000;
        overdue.visit(resume, resume); // the old watermark still holds until the source emits a new one
        assertThat(overdue.millis(resume + 200)).isEqualTo(200);
        overdue.watermark(resume - 5_001);
        assertThat(overdue.millis(resume + 1_000)).isZero();
    }

    /** IDLE_TIMEOUT_SECONDS=0 disables Flink idleness, so no gap may reset or hide the measurement either. */
    @Test
    void zeroIdleTimeoutNeverResets() {
        var everySecond = new MinuteOverdue(5_000, NO_IDLENESS);
        for (long t = M; t < M + 600_000; t += 1_000) {
            everySecond.visit(t, t);
        }
        assertThat(everySecond.millis(M + 600_000)).isEqualTo(535_000);

        var sparse = new MinuteOverdue(5_000, NO_IDLENESS);
        for (long t = M; t < M + 600_000; t += 120_000) {
            sparse.visit(t, t);
        }
        assertThat(sparse.millis(M + 600_000)).isEqualTo(535_000);
    }

    /** The job's operator forwards watermarks and clears its own state on them, with no record in between. */
    @Test
    void theOperatorClearsOnAWatermarkAlone() throws Exception {
        var operator = new PostcodeAggregationJob.Visits(Duration.ofSeconds(5), Duration.ZERO);
        try (var harness = new OneInputStreamOperatorTestHarness<PageviewEnvelope, PostcodeCount>(operator)) {
            harness.open();
            PageviewEnvelope visit = Envelopes.visit("SW19", "2026-12-12T10:00:10Z", "2026-12-12T10:00:10Z");
            harness.processElement(new StreamRecord<>(visit, visit.eventMillis()));
            assertThat(operator.overdueMillis(M)).isEqualTo(175_000);

            long watermark = Instant.parse("2026-12-12T10:03:54.999Z").toEpochMilli();
            harness.processWatermark(new Watermark(watermark));
            assertThat(operator.overdueMillis(M)).isZero();
            assertThat(harness.getOutput()).contains(new Watermark(watermark));
            assertThat(harness.extractOutputValues()).singleElement()
                    .satisfies(v -> assertThat(v.postcode()).isEqualTo("SW19"));
        }
    }
}
