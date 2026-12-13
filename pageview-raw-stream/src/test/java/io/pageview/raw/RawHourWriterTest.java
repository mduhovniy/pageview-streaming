package io.pageview.raw;

import io.pageview.common.flink.Envelopes.Transport;
import io.pageview.common.flink.PageviewEnvelope;
import io.pageview.common.store.InMemoryObjectStore;
import io.pageview.common.store.ObjectStoreSpec;
import io.pageview.common.store.Publishers;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.UUID;

import static io.pageview.common.flink.Envelopes.t;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RawHourWriterTest {

    private static final String H10 = "raw/year=2026/day=12-12/hour-10.ndjson";
    private static final String H11 = "raw/year=2026/day=12-12/hour-11.ndjson";

    private final String name = "raw-" + UUID.randomUUID();
    private final InMemoryObjectStore store = InMemoryObjectStore.named(name);

    @AfterEach
    void drop() {
        InMemoryObjectStore.drop(name);
    }

    private KeyedOneInputStreamOperatorTestHarness<Integer, PageviewEnvelope, String> harness() throws Exception {
        return ProcessFunctionTestHarnesses.forKeyedProcessFunction(
                new RawHourWriter(ObjectStoreSpec.of("memory://" + name), Duration.ofSeconds(15)), e -> 0, Types.INT);
    }

    private KeyedOneInputStreamOperatorTestHarness<Integer, PageviewEnvelope, String> restored(OperatorSubtaskState state)
            throws Exception {
        var h = new KeyedOneInputStreamOperatorTestHarness<Integer, PageviewEnvelope, String>(
                new KeyedProcessOperator<>(new RawHourWriter(ObjectStoreSpec.of("memory://" + name), Duration.ofSeconds(15))),
                e -> 0, Types.INT);
        h.initializeState(state);
        h.open();
        return h;
    }

    private Transport transport = Transport.KAFKA;

    private void send(KeyedOneInputStreamOperatorTestHarness<Integer, PageviewEnvelope, String> h,
                      long n, String value, String arrivalIso) throws Exception {
        h.processElement(transport.visit(n, UUID.randomUUID().toString(), value, t(arrivalIso)), t(arrivalIso));
    }

    private String body(String key) {
        return new String(store.get(key).orElseThrow().body(), StandardCharsets.UTF_8);
    }

    @Test
    void currentHourBecomesReadableAfterTheRefreshInterval() throws Exception {
        try (var h = harness()) {
            h.setProcessingTime(0);
            send(h, 0, "{\"a\":1}", "2026-12-12T10:04:42Z");
            send(h, 1, "not json at all", "2026-12-12T10:04:43Z");
            assertThat(store.list("raw/")).isEmpty();
            h.setProcessingTime(15_000);
            assertThat(body(H10)).isEqualTo("{\"a\":1}\nnot json at all\n");
            assertThat(store.head(H10).orElseThrow().metadata())
                    .containsEntry(Publishers.META_SOURCE, "kafka:pageviews:0")
                    .containsEntry(Publishers.META_MAX_SEQUENCE, "1");
            // No new data: no rewrite.
            int writes = store.writeCount();
            h.setProcessingTime(45_000);
            assertThat(store.writeCount()).isEqualTo(writes);
        }
    }

    @Test
    void bytesAreCopiedVerbatim() throws Exception {
        String odd = "{ \"user_id\" : 1,\"postcode\":\"SW19\" ,\"webpage\":\"é\",\"timestamp\":1 }";
        try (var h = harness()) {
            send(h, 0, odd, "2026-12-12T10:00:00Z");
            h.setProcessingTime(15_000);
            assertThat(store.get(H10).orElseThrow().body()).isEqualTo((odd + "\n").getBytes(StandardCharsets.UTF_8));
        }
    }

    @Test
    void hourRollsOverOnArrivalTimeAndFinalSnapshotIsFlushed() throws Exception {
        try (var h = harness()) {
            send(h, 0, "a", "2026-12-12T10:59:58Z");
            send(h, 1, "b", "2026-12-12T10:59:59Z");
            // No refresh yet; the next hour's first record closes hour 10 and flushes it.
            send(h, 2, "c", "2026-12-12T11:00:00Z");
            assertThat(body(H10)).isEqualTo("a\nb\n");
            h.setProcessingTime(15_000);
            assertThat(body(H11)).isEqualTo("c\n");
        }
    }

    @Test
    void quietHourIsClosedByTheWatermark() throws Exception {
        try (var h = harness()) {
            send(h, 0, "a", "2026-12-12T10:30:00Z");
            h.processWatermark(t("2026-12-12T11:00:00Z"));
            assertThat(body(H10)).isEqualTo("a\n");
        }
    }

    @Test
    void multilineValuesAreSkippedNotAltered() throws Exception {
        try (var h = harness()) {
            send(h, 0, "line1\nline2", "2026-12-12T10:00:00Z");
            send(h, 1, "ok", "2026-12-12T10:00:01Z");
            h.setProcessingTime(15_000);
            assertThat(body(H10)).isEqualTo("ok\n");
        }
    }

    @ParameterizedTest
    @EnumSource(Transport.class)
    void restoreAfterAPutBeforeTheCheckpointCannotRegressTheVisibleObject(Transport transport) throws Exception {
        this.transport = transport;
        OperatorSubtaskState checkpoint;
        try (var h = harness()) {
            send(h, 0, "a", "2026-12-12T10:00:00Z");
            checkpoint = h.snapshot(1, 1);
            send(h, 1, "b", "2026-12-12T10:00:01Z");
            h.setProcessingTime(15_000); // PUT with offsets 0..1, then the job "crashes" before checkpoint 2
            assertThat(body(H10)).isEqualTo("a\nb\n");
        }
        try (var h = restored(checkpoint)) {
            // The restored buffer holds only "a"; a refresh must not replace the newer object.
            h.setProcessingTime(30_000);
            assertThat(body(H10)).isEqualTo("a\nb\n");
            // Replay of offset 1 rebuilds the identical snapshot, which is accepted as a retry.
            send(h, 1, "b", "2026-12-12T10:00:01Z");
            send(h, 2, "c", "2026-12-12T10:00:02Z");
            h.setProcessingTime(60_000);
            assertThat(body(H10)).isEqualTo("a\nb\nc\n");
        }
    }

    @ParameterizedTest
    @EnumSource(Transport.class)
    void writerWithoutStateExtendsAnExistingHourInsteadOfReplacingIt(Transport transport) throws Exception {
        this.transport = transport;
        try (var h = harness()) {
            send(h, 0, "a", "2026-12-12T10:00:00Z");
            send(h, 1, "b", "2026-12-12T10:00:01Z");
            h.setProcessingTime(15_000);
        }
        // A fresh writer with no checkpoint, e.g. resubmitted from group offsets after its state was lost.
        try (var h = harness()) {
            send(h, 1, "b", "2026-12-12T10:00:01Z"); // already archived: skipped
            send(h, 2, "c", "2026-12-12T10:00:02Z");
            h.setProcessingTime(15_000);
            assertThat(body(H10)).isEqualTo("a\nb\nc\n");
            assertThat(store.head(H10).orElseThrow().metadata())
                    .containsEntry(Publishers.META_SOURCE, transport.stream)
                    .containsEntry(Publishers.META_MAX_SEQUENCE, transport.sequence(2))
                    .containsEntry(Publishers.META_RECORDS, "3");
        }
    }

    /** A backwards arrival clock across a UTC hour goes to the closed hour's object; the open hour stays intact. */
    @ParameterizedTest
    @EnumSource(Transport.class)
    void regressedArrivalIsAppendedToTheClosedHourWithTheSameGuard(Transport transport) throws Exception {
        this.transport = transport;
        try (var h = harness()) {
            send(h, 0, "a", "2026-12-12T10:59:59.900Z");
            send(h, 1, "b", "2026-12-12T11:00:00.100Z");   // closes hour 10
            send(h, 2, "late-stamp", "2026-12-12T10:59:59.950Z"); // the clock jumped back 150 ms
            send(h, 3, "c", "2026-12-12T11:00:00.200Z");
            h.setProcessingTime(15_000);
            assertThat(body(H10)).isEqualTo("a\nlate-stamp\n");
            assertThat(store.head(H10).orElseThrow().metadata())
                    .containsEntry(Publishers.META_MAX_SEQUENCE, transport.sequence(2))
                    .containsEntry(Publishers.META_RECORDS, "2");
            assertThat(body(H11)).isEqualTo("b\nc\n");
            // Replay of the same regressed record after a restore is recognised and skipped.
            send(h, 2, "late-stamp", "2026-12-12T10:59:59.950Z");
            assertThat(body(H10)).isEqualTo("a\nlate-stamp\n");
        }
    }

    @Test
    void smallBackwardsJumpInsideTheOpenHourKeepsArrivalOrder() throws Exception {
        transport = Transport.KINESIS;
        try (var h = harness()) {
            send(h, 0, "a", "2026-12-12T10:30:00.500Z");
            send(h, 1, "b", "2026-12-12T10:30:00.100Z");
            h.setProcessingTime(15_000);
            assertThat(body(H10)).isEqualTo("a\nb\n");
        }
    }

    @Test
    void anotherTransportCannotExtendAnExistingHour() throws Exception {
        try (var h = harness()) {
            send(h, 0, "a", "2026-12-12T10:00:00Z");
            h.setProcessingTime(15_000);
        }
        transport = Transport.KINESIS;
        try (var h = harness()) {
            assertThatThrownBy(() -> send(h, 1, "b", "2026-12-12T10:00:01Z"))
                    .isInstanceOf(io.pageview.common.stream.SourcePosition.CrossStreamException.class);
        }
        assertThat(body(H10)).isEqualTo("a\n");
    }
}
