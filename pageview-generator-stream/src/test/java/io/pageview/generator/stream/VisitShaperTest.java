package io.pageview.generator.stream;

import io.pageview.common.PageviewParser;
import io.pageview.common.traffic.PostcodeCatalogue;
import io.pageview.common.traffic.TrafficConfig;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class VisitShaperTest {

    /** 2026-12-12T10:04:42Z, mid-second so the stamped visit second is unambiguous. */
    private static final long NOW = Instant.parse("2026-12-12T10:04:42.250Z").toEpochMilli();

    private static KeyedOneInputStreamOperatorTestHarness<Integer, Long, OutgoingRecord> harness(
            TrafficConfig c, OperatorSubtaskState restore) throws Exception {
        return harness(c, restore, -1);
    }

    private static KeyedOneInputStreamOperatorTestHarness<Integer, Long, OutgoingRecord> harness(
            TrafficConfig c, OperatorSubtaskState restore, int probeGrace) throws Exception {
        return harness(c, restore, probeGrace, 0L);
    }

    private static KeyedOneInputStreamOperatorTestHarness<Integer, Long, OutgoingRecord> harness(
            TrafficConfig c, OperatorSubtaskState restore, int probeGrace, long leadMillis) throws Exception {
        var h = new KeyedOneInputStreamOperatorTestHarness<Integer, Long, OutgoingRecord>(
                new KeyedProcessOperator<>(new VisitShaper(c, probeGrace, leadMillis)), i -> 0, Types.INT);
        if (restore != null) {
            h.initializeState(restore);
        }
        h.open();
        return h;
    }

    private static TrafficConfig config(double late, double dup) {
        return new TrafficConfig(1, late, 2, dup, 42);
    }

    private static List<OutgoingRecord> visits(KeyedOneInputStreamOperatorTestHarness<Integer, Long, OutgoingRecord> h) {
        return h.extractOutputValues().stream().filter(r -> !r.progress).toList();
    }

    @Test
    void withoutAnomaliesEachIndexIsOneValidVisitAtTheCurrentSecond() throws Exception {
        try (var h = harness(config(0, 0), null)) {
            h.setProcessingTime(NOW);
            for (long i = 0; i < 100; i++) {
                h.processElement(i, NOW);
            }
            List<OutgoingRecord> out = visits(h);
            assertThat(out).hasSize(100);
            assertThat(out).extracting(r -> r.eventId).doesNotHaveDuplicates();
            for (OutgoingRecord r : out) {
                var parsed = PageviewParser.parse(r.value);
                assertThat(parsed.valid()).isTrue();
                assertThat(parsed.pageview().timestamp()).isEqualTo(NOW / 1000);
                assertThat(parsed.pageview().userId()).isEqualTo(r.userId);
                assertThat(PostcodeCatalogue.standard().postcodes()).contains(parsed.pageview().postcode());
            }
        }
    }

    @Test
    void everyVisitLateAndDuplicatedIsHeldForWholeMinutesThenReleasedByteForByte() throws Exception {
        try (var h = harness(config(100, 100), null)) {
            h.setProcessingTime(NOW);
            h.processElement(0L, NOW);
            h.processElement(1L, NOW);
            assertThat(visits(h)).isEmpty();
            long release = (NOW / 1000) * 1000 + 120_000;   // visit second + 2 whole minutes
            h.setProcessingTime(release - 1);
            assertThat(visits(h)).isEmpty();
            h.setProcessingTime(release);
            List<OutgoingRecord> out = visits(h);
            assertThat(out).hasSize(4);
            assertThat(out.get(1).eventId).isEqualTo(out.get(0).eventId);
            assertThat(out.get(1).value).isEqualTo(out.get(0).value);
            assertThat(out.get(3).value).isEqualTo(out.get(2).value);
            assertThat(out.get(0).eventId).isNotEqualTo(out.get(2).eventId);
            // The original visit time is preserved, so the visit misses its minute's cutoff.
            assertThat(PageviewParser.parse(out.get(0).value).pageview().timestamp()).isEqualTo(NOW / 1000);
        }
    }

    @Test
    void duplicateWithoutDelayLeavesImmediatelyWithTheSameIdAndBytes() throws Exception {
        try (var h = harness(config(0, 100), null)) {
            h.setProcessingTime(NOW);
            h.processElement(7L, NOW);
            List<OutgoingRecord> out = visits(h);
            assertThat(out).hasSize(2);
            assertThat(out.get(0)).isEqualTo(out.get(1));
        }
    }

    @Test
    void progressFlowsWhileQuiet() throws Exception {
        try (var h = harness(config(100, 0), null)) {
            h.setProcessingTime(NOW);
            h.processElement(0L, NOW);              // held: nothing business leaves for two minutes
            for (int s = 1; s <= 5; s++) {
                h.setProcessingTime(NOW + s * 1000L);
            }
            assertThat(h.extractOutputValues()).filteredOn(r -> r.progress).hasSize(5);
            assertThat(h.extractOutputValues()).filteredOn(r -> r.progress)
                    .allSatisfy(r -> assertThat(r.value).isEmpty());
        }
    }

    @Test
    void noProgressWhileVisitsFlow() throws Exception {
        try (var h = harness(config(0, 0), null)) {
            // A visit every 500 ms: there is always a business record within the last second.
            for (int s = 0; s <= 10; s++) {
                h.setProcessingTime(NOW + s * 500L);
                h.processElement((long) s, NOW);
            }
            assertThat(h.extractOutputValues()).filteredOn(r -> r.progress).isEmpty();
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 5, 75, 3600})
    void startupMinuteProvesAdmissionDedupAndLateCutoffAcrossRestore(int grace) throws Exception {
        long start = Instant.parse("2026-12-12T10:00:00Z").toEpochMilli();
        long deadline = start + 60_000L + 1000L * grace;
        OperatorSubtaskState checkpoint;
        List<OutgoingRecord> onTime;
        try (var h = harness(config(100, 100), null, grace)) {
            // Starting too near the previous cutoff must wait for the next minute.
            h.setProcessingTime(deadline - 61_000L);
            h.processElement(0L, 0);
            assertThat(visits(h)).isEmpty();
            h.setProcessingTime(deadline - 59_000L);
            h.processElement(1L, 0);
            onTime = visits(h);
            assertThat(onTime).hasSize(5);
            assertThat(onTime.get(0)).isEqualTo(onTime.get(1));
            assertThat(onTime.stream().map(r -> r.eventId).distinct().count()).isEqualTo(4);
            assertThat(onTime).allSatisfy(r -> assertThat(r.timestampSeconds).isEqualTo(start / 1000));
            checkpoint = h.snapshot(1, deadline - 58_000L);
        }
        try (var h = harness(config(100, 100), checkpoint, grace)) {
            h.setProcessingTime(deadline);
            h.processElement(2L, 0);
            assertThat(visits(h)).isEmpty();
            h.setProcessingTime(deadline + 2000L);
            h.processElement(3L, 0);
            var late = visits(h).get(0);
            assertThat(late.timestampSeconds).isEqualTo(start / 1000);
            assertThat(onTime).extracting(r -> r.eventId).doesNotContain(late.eventId);
            h.setProcessingTime(deadline + 122_000L);
            // The first ordinary delayed visit and its duplicate follow the late probe.
            assertThat(visits(h)).hasSize(3);
            assertThat(visits(h).get(1)).isEqualTo(visits(h).get(2));
            assertThat(visits(h).get(1).timestampSeconds).isGreaterThanOrEqualTo(deadline / 1000);
        }
    }

    @Test
    void changingGraceOnRestoreDoesNotMoveTheProbeToAnotherMinute() throws Exception {
        long start = Instant.parse("2026-12-12T10:00:00Z").toEpochMilli();
        OperatorSubtaskState checkpoint;
        try (var h = harness(config(0, 0), null, 5)) {
            h.setProcessingTime(start + 10_000L);
            h.processElement(0L, 0);
            assertThat(visits(h)).hasSize(5);
            checkpoint = h.snapshot(1, start + 11_000L);
        }
        try (var h = harness(config(0, 0), checkpoint, 75)) {
            h.setProcessingTime(start + 67_000L);
            h.processElement(1L, 0);
            assertThat(visits(h)).isEmpty();
            h.setProcessingTime(start + 137_000L);
            h.processElement(2L, 0);
            assertThat(visits(h)).extracting(visit -> visit.timestampSeconds)
                    .containsExactly(start / 1000, start / 1000 + 137);
        }
    }

    @Test
    void onlyDurableTimestampsReachTheSinkAndReplayBytesSurviveDowntime() throws Exception {
        OperatorSubtaskState saved;
        OutgoingRecord original;
        try (var h = harness(config(0, 0), null, -1, 20_000)) {
            h.setProcessingTime(NOW);
            h.processElement(0L, NOW);
            saved = h.snapshot(1, NOW + 10_000);
            h.processElement(1L, NOW);
            h.setProcessingTime(NOW + 20_000);
            assertThat(visits(h)).isEmpty();
            h.notifyOfCompletedCheckpoint(1);
            h.setProcessingTime(NOW + 21_000);
            assertThat(visits(h)).hasSize(1);
            original = visits(h).get(0);
            assertThat(original.timestampSeconds).isEqualTo(NOW / 1000 + 20);
        }
        try (var h = harness(config(0, 0), saved, -1, 20_000)) {
            h.setProcessingTime(NOW + 300_000);
            assertThat(visits(h)).containsExactly(original);
            h.processElement(1L, NOW + 300_000);
            h.snapshot(2, NOW + 310_000);
            h.notifyOfCompletedCheckpoint(2);
            h.setProcessingTime(NOW + 320_000);
            assertThat(visits(h)).hasSize(2);
            assertThat(visits(h).get(1).timestampSeconds).isEqualTo(NOW / 1000 + 320);
        }
    }

    @Test
    void restoreKeepsPendingVisitsAndReproducesIdsOfReplayedIndices() throws Exception {
        OperatorSubtaskState checkpoint;
        String idOfIndex5;
        OutgoingRecord heldOriginal;
        try (var h = harness(config(100, 0), null)) {
            h.setProcessingTime(NOW);
            h.processElement(4L, NOW);
            checkpoint = h.snapshot(1, NOW);
            h.processElement(5L, NOW);                         // after the checkpoint: will be replayed
            h.setProcessingTime((NOW / 1000) * 1000 + 120_000);
            List<OutgoingRecord> released = visits(h);
            heldOriginal = released.get(0);
            idOfIndex5 = released.get(1).eventId;
        }
        try (var h = harness(config(100, 0), checkpoint)) {
            // The job was down past the release time: the restored timer fires on the first time advance.
            h.setProcessingTime(NOW + 300_000);
            assertThat(visits(h)).containsExactly(heldOriginal);
            h.processElement(5L, NOW + 300_000);                // replay of the index after the checkpoint
            h.setProcessingTime(NOW + 600_000);
            assertThat(visits(h)).extracting(r -> r.eventId).contains(idOfIndex5);
        }
        // A run without state uses a fresh salt, so its ids never collide with an earlier run's.
        try (var h = harness(config(0, 0), null)) {
            h.setProcessingTime(NOW);
            h.processElement(4L, NOW);
            assertThat(visits(h).get(0).eventId).isNotEqualTo(heldOriginal.eventId);
        }
    }
}
