package io.pageview.agg;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class MinuteCounterTest {

    private static long t(String iso) {
        return Instant.parse(iso).toEpochMilli();
    }

    private static KeyedOneInputStreamOperatorTestHarness<Long, VisitEvent, MinuteResult> harness() throws Exception {
        return ProcessFunctionTestHarnesses.forKeyedProcessFunction(
                new MinuteCounter(Duration.ofSeconds(5), Duration.ofHours(1)), MinuteCounter::keyOf, Types.LONG);
    }

    private static void send(KeyedOneInputStreamOperatorTestHarness<Long, VisitEvent, MinuteResult> h,
                             String postcode, String event, long brokerMillis) throws Exception {
        h.processElement(new VisitEvent(postcode, t(event), brokerMillis, 0), brokerMillis);
    }

    @Test
    void cutoffIsMinuteEndPlusGraceExclusive() throws Exception {
        try (var h = harness()) {
            send(h, "SW19", "2026-12-12T10:04:58Z", t("2026-12-12T10:05:04.999Z")); // +4.999 s: counts
            send(h, "SW19", "2026-12-12T10:04:59Z", t("2026-12-12T10:05:05.000Z")); // +5.000 s: late
            h.processWatermark(t("2026-12-12T10:05:05Z"));
            assertThat(h.extractOutputValues()).containsExactly(new MinuteResult(
                    t("2026-12-12T10:04:00Z"), t("2026-12-12T10:05:05Z"), new String[]{"SW19"}, new long[]{1}));
        }
    }

    @Test
    void graceIsRelativeToMinuteEndNotEventTime() throws Exception {
        try (var h = harness()) {
            send(h, "EC2", "2026-12-12T10:04:01Z", t("2026-12-12T10:04:50Z"));
            h.processWatermark(t("2026-12-12T10:05:05Z"));
            assertThat(h.extractOutputValues()).hasSize(1);
        }
    }

    @Test
    void oneResultPerMinuteWithAllPostcodesSorted() throws Exception {
        try (var h = harness()) {
            send(h, "SW19", "2026-12-12T10:04:42Z", t("2026-12-12T10:04:42Z"));
            send(h, "SW19", "2026-12-12T10:04:42Z", t("2026-12-12T10:04:44Z"));
            send(h, "EC2", "2026-12-12T10:04:57Z", t("2026-12-12T10:04:57Z"));
            send(h, "SW19", "2026-12-12T10:04:58Z", t("2026-12-12T10:05:03Z"));
            send(h, "W1", "2026-12-12T10:05:01Z", t("2026-12-12T10:05:03Z"));
            h.processWatermark(t("2026-12-12T10:05:04.999Z"));
            assertThat(h.extractOutputValues()).isEmpty();
            h.processWatermark(t("2026-12-12T10:05:05Z"));
            assertThat(h.extractOutputValues()).containsExactly(new MinuteResult(
                    t("2026-12-12T10:04:00Z"), t("2026-12-12T10:05:05Z"),
                    new String[]{"EC2", "SW19"}, new long[]{1, 3}));
            h.processWatermark(t("2026-12-12T10:06:05Z"));
            assertThat(h.extractOutputValues()).hasSize(2);
            assertThat(h.extractOutputValues().get(1).postcodes).containsExactly("W1");
        }
    }

    @Test
    void closedMinuteIsNeverReopenedEvenIfBrokerClockRegresses() throws Exception {
        try (var h = harness()) {
            send(h, "SW19", "2026-12-12T10:04:10Z", t("2026-12-12T10:04:10Z"));
            h.processWatermark(t("2026-12-12T10:05:06Z"));
            // A regressed broker timestamp before the cutoff must still be late.
            send(h, "SW19", "2026-12-12T10:04:20Z", t("2026-12-12T10:05:01Z"));
            h.processWatermark(t("2026-12-12T10:07:00Z"));
            assertThat(h.extractOutputValues()).hasSize(1);
            assertThat(h.extractOutputValues().get(0).counts).containsExactly(1);
        }
    }

    @Test
    void emptyMinutesAreOmitted() throws Exception {
        try (var h = harness()) {
            send(h, "SW19", "2026-12-12T10:04:10Z", t("2026-12-12T10:06:00Z")); // late only
            h.processWatermark(t("2026-12-12T10:10:00Z"));
            assertThat(h.extractOutputValues()).isEmpty();
        }
    }

    @Test
    void stateSurvivesSnapshotAndRestore() throws Exception {
        var snapshot = (org.apache.flink.runtime.checkpoint.OperatorSubtaskState) null;
        try (var h = harness()) {
            send(h, "SW19", "2026-12-12T10:04:10Z", t("2026-12-12T10:04:10Z"));
            snapshot = h.snapshot(1L, t("2026-12-12T10:04:11Z"));
        }
        try (var h = new KeyedOneInputStreamOperatorTestHarness<Long, VisitEvent, MinuteResult>(
                new KeyedProcessOperator<>(new MinuteCounter(Duration.ofSeconds(5), Duration.ofHours(1))),
                MinuteCounter::keyOf, Types.LONG)) {
            h.initializeState(snapshot);
            h.open();
            send(h, "SW19", "2026-12-12T10:04:30Z", t("2026-12-12T10:04:30Z"));
            h.processWatermark(t("2026-12-12T10:05:05Z"));
            assertThat(h.extractOutputValues()).hasSize(1);
            assertThat(h.extractOutputValues().get(0).counts).containsExactly(2);
        }
    }
}
