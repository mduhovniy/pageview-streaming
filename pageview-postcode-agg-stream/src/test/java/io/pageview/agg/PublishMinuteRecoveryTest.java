package io.pageview.agg;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.transformations.OneInputTransformation;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** A closed minute stays closed across a restore, even when a late partial reaches a fresh window. */
class PublishMinuteRecoveryTest {

    private static final long M = Instant.parse("2026-12-12T10:04:00Z").toEpochMilli();
    private static final long MINUTE = 60_000;

    @SuppressWarnings("unchecked")
    private static KeyedOneInputStreamOperatorTestHarness<Byte, PostcodeCount, MinuteResult> harness() throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        var stream = env.fromData(new PostcodeCount("SW19", 0, 1))
                .windowAll(TumblingEventTimeWindows.of(Duration.ofMinutes(1)))
                .process(new PublishMinute());
        var transform = (OneInputTransformation<PostcodeCount, MinuteResult>) stream.getTransformation();
        return new KeyedOneInputStreamOperatorTestHarness<>(transform.getOperatorFactory(),
                (org.apache.flink.api.java.functions.KeySelector<PostcodeCount, Byte>) transform.getStateKeySelector(),
                (TypeInformation<Byte>) transform.getStateKeyType());
    }

    private static StreamRecord<PostcodeCount> partial(String postcode, long count, long minute) {
        return new StreamRecord<>(new PostcodeCount(postcode, 0, count), minute + MINUTE - 1);
    }

    @Test
    void lateVisitAfterRestoreCannotRepublishAClosedMinute() throws Exception {
        OperatorSubtaskState checkpoint;
        try (var h = harness()) {
            h.open();
            h.processElement(partial("SW19", 3, M));
            h.processElement(partial("EC2", 1, M));
            h.processWatermark(M + MINUTE - 1);
            assertThat(h.extractOutputValues()).containsExactly(new MinuteResult(M, Map.of("SW19", 3L, "EC2", 1L)));
            checkpoint = h.snapshot(1, 1);
        }
        try (var h = harness()) {
            h.initializeState(checkpoint);
            h.open();
            // The first record after restore arrives before any watermark and opens a fresh window for M.
            h.processElement(partial("SW19", 1, M));
            h.processElement(partial("N1", 2, M + MINUTE));
            h.processWatermark(M + 2 * MINUTE - 1);
            h.processElement(partial("N1", 5, M + 2 * MINUTE));
            h.processWatermark(M + 3 * MINUTE - 1);
            assertThat(h.extractOutputValues()).containsExactly(
                    new MinuteResult(M + MINUTE, Map.of("N1", 2L)),
                    new MinuteResult(M + 2 * MINUTE, Map.of("N1", 5L)));
        }
    }
}
