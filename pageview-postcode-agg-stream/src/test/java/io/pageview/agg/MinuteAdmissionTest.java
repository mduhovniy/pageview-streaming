package io.pageview.agg;

import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MinuteAdmissionTest {

    private static final Duration GRACE = Duration.ofSeconds(5);

    private static StreamRecord<VisitEvent> visit(long payload, long broker) {
        return new StreamRecord<>(new VisitEvent("SW19", payload, broker, "kafka:pageviews:0@0"), broker);
    }

    @Test
    void checksEveryAppendEvenWhenABurstArrivesBeforeTheNextWatermark() throws Exception {
        var operator = new MinuteAdmission(GRACE);
        try (var h = new OneInputStreamOperatorTestHarness<>(operator)) {
            h.open();
            h.processElement(visit(58_000, 64_999));
            h.processElement(visit(59_000, 65_000));
            h.processElement(visit(59_000, 65_001));
            h.processElement(visit(59_000, 65_156));
            assertThat(h.extractOutputValues()).extracting(v -> v.arrivalMillis).containsExactly(64_999L);
            assertThat(((StreamRecord<?>) h.getOutput().element()).getTimestamp()).isEqualTo(58_000L);
            assertThat(operator.overdueMillis(66_000)).isEqualTo(1_000L);

            // The source uses max broker timestamp - 1. The minute ends at event watermark 59,999.
            h.processWatermark(new Watermark(64_998));
            assertThat(operator.overdueMillis(66_000)).isEqualTo(1_000L);
            h.processWatermark(new Watermark(64_999));
            assertThat(h.getOutput()).endsWith(new Watermark(59_998), new Watermark(59_999));
            assertThat(operator.overdueMillis(66_000)).isZero();
        }
    }

    @Test
    void neverOpensAnEmptyMinuteOrReopensOneAfterClockRegression() throws Exception {
        var operator = new MinuteAdmission(GRACE);
        try (var h = new OneInputStreamOperatorTestHarness<>(operator)) {
            h.open();
            h.processElement(visit(1_000, 65_001));
            assertThat(operator.overdueMillis(70_000)).isZero();
            h.processWatermark(new Watermark(64_999));
            h.processElement(visit(59_000, 64_000));
            h.processElement(visit(60_000, 65_002));
            assertThat(h.extractOutputValues()).extracting(v -> v.eventMillis).containsExactly(60_000L);
        }
    }

    @Test
    void restoresPendingMinutesAndClosedBoundaryWithoutAnotherVisit() throws Exception {
        OperatorSubtaskState saved;
        try (var h = new OneInputStreamOperatorTestHarness<>(new MinuteAdmission(GRACE))) {
            h.open();
            h.processElement(visit(1_000, 50_000));
            h.processElement(visit(61_000, 64_000));
            h.processWatermark(new Watermark(64_999));
            saved = h.snapshot(1, 65_000);
        }
        var restored = new MinuteAdmission(GRACE);
        try (var h = new OneInputStreamOperatorTestHarness<>(restored)) {
            h.initializeState(saved);
            h.open();
            assertThat(restored.overdueMillis(127_000)).isEqualTo(2_000L);
            h.processElement(visit(59_000, 64_000));
            assertThat(h.extractOutputValues()).isEmpty();
            h.processWatermark(new Watermark(124_999));
            assertThat(restored.overdueMillis(127_000)).isZero();
            assertThat(h.getOutput()).containsExactly(new Watermark(119_999));
        }
    }

    @Test
    void zeroGraceClosesAtMinuteEndAndBoundedSourcesKeepTheirFinalWatermark() throws Exception {
        try (var h = new OneInputStreamOperatorTestHarness<>(new MinuteAdmission(Duration.ZERO))) {
            h.open();
            h.processElement(visit(1_000, 59_999));
            h.processElement(visit(59_000, 60_000));
            h.processWatermark(Watermark.MAX_WATERMARK);
            assertThat(h.extractOutputValues()).extracting(v -> v.eventMillis).containsExactly(1_000L);
            assertThat(h.getOutput()).endsWith(Watermark.MAX_WATERMARK);
        }
        assertThatThrownBy(() -> new MinuteAdmission(Duration.ofMillis(-1)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /** The exact millisecond either side of the deadline for the default, zero and a different configured wait. */
    @ParameterizedTest
    @ValueSource(ints = {0, 5, 10})
    void cutoffIsExclusiveAtMinuteEndPlusGrace(int graceSeconds) throws Exception {
        long end = java.time.Instant.parse("2026-12-31T23:59:00Z").toEpochMilli() + 60_000; // crosses UTC midnight
        long cutoff = end + graceSeconds * 1000L;
        var operator = new MinuteAdmission(Duration.ofSeconds(graceSeconds));
        try (var h = new OneInputStreamOperatorTestHarness<>(operator)) {
            h.open();
            h.processElement(visit(end - 1_000, cutoff - 1));   // +4.999 s with the default grace: counts
            h.processElement(visit(end - 1_000, cutoff));       // +5.000 s: late, raw only
            assertThat(h.extractOutputValues()).extracting(v -> v.arrivalMillis).containsExactly(cutoff - 1);
        }
    }
}
