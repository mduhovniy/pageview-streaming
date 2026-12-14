package io.pageview.common.store;

import io.pageview.common.stream.SourcePosition;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PublishersTest {

    private final String name = UUID.randomUUID().toString();
    private final ObjectStore s = ObjectStoreSpec.of("memory://" + name).open();

    @AfterEach
    void cleanup() {
        InMemoryObjectStore.drop(name);
    }

    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static SourcePosition kafka(long offset) {
        return SourcePosition.kafka("pageviews", 0, offset);
    }

    private static SourcePosition kinesis(String sequence) {
        return new SourcePosition("kinesis:pageviews-test:shardId-000000000000", sequence);
    }

    @Test
    void createOnceIsIdempotentAndKeepsTheOriginalOnConflict() {
        assertThat(Publishers.createOnce(s, "agg/m.ndjson", b("a\n"), 1)).isEqualTo(Publishers.CreateOutcome.CREATED);
        assertThat(Publishers.createOnce(s, "agg/m.ndjson", b("a\n"), 1)).isEqualTo(Publishers.CreateOutcome.IDENTICAL_EXISTS);
        assertThat(Publishers.createOnce(s, "agg/m.ndjson", b("b\n"), 1)).isEqualTo(Publishers.CreateOutcome.CONFLICT);
        assertThat(new String(s.get("agg/m.ndjson").orElseThrow().body(), StandardCharsets.UTF_8)).isEqualTo("a\n");
    }

    @Test
    void snapshotNeverRegresses() {
        assertThat(Publishers.publishSnapshot(s, "raw/h.ndjson", b("1\n"), kafka(10), 1)).isEqualTo(Publishers.SnapshotOutcome.CREATED);
        assertThat(Publishers.publishSnapshot(s, "raw/h.ndjson", b("1\n2\n"), kafka(12), 2)).isEqualTo(Publishers.SnapshotOutcome.REPLACED);
        // A restored job replays an older snapshot: the visible object must not go back.
        assertThat(Publishers.publishSnapshot(s, "raw/h.ndjson", b("1\n"), kafka(10), 1))
                .isEqualTo(Publishers.SnapshotOutcome.SKIPPED_NEWER_EXISTS);
        assertThat(Publishers.publishSnapshot(s, "raw/h.ndjson", b("1\n2\n"), kafka(12), 2)).isEqualTo(Publishers.SnapshotOutcome.IDENTICAL);
        assertThat(s.head("raw/h.ndjson").orElseThrow().metadata())
                .containsEntry(Publishers.META_SOURCE, "kafka:pageviews:0")
                .containsEntry(Publishers.META_MAX_SEQUENCE, "12");
    }

    @Test
    void equalOffsetWithDifferentContentFails() {
        Publishers.publishSnapshot(s, "raw/h.ndjson", b("1\n"), kafka(10), 1);
        assertThatThrownBy(() -> Publishers.publishSnapshot(s, "raw/h.ndjson", b("X\n"), kafka(10), 1))
                .isInstanceOf(Publishers.SnapshotConflictException.class);
    }

    @Test
    void kinesisSequencesWiderThan64BitsCompareNumerically() {
        String nines = "9".repeat(56);       // lexically greater than the next value
        String next = "1" + "0".repeat(56);  // numerically greater, one digit longer, above Long.MAX_VALUE
        assertThat(Publishers.publishSnapshot(s, "raw/h.ndjson", b("1\n"), kinesis(nines), 1))
                .isEqualTo(Publishers.SnapshotOutcome.CREATED);
        assertThat(Publishers.publishSnapshot(s, "raw/h.ndjson", b("1\n2\n"), kinesis(next), 2))
                .isEqualTo(Publishers.SnapshotOutcome.REPLACED);
        assertThat(Publishers.publishSnapshot(s, "raw/h.ndjson", b("1\n"), kinesis(nines), 1))
                .isEqualTo(Publishers.SnapshotOutcome.SKIPPED_NEWER_EXISTS);
    }

    @Test
    void anObjectFromAnotherStreamIsAConflict() {
        Publishers.publishSnapshot(s, "raw/h.ndjson", b("1\n"), kafka(10), 1);
        assertThatThrownBy(() -> Publishers.publishSnapshot(s, "raw/h.ndjson", b("1\n2\n"), kinesis("5"), 2))
                .isInstanceOf(Publishers.SnapshotConflictException.class)
                .hasMessageContaining("different streams");
        assertThat(new String(s.get("raw/h.ndjson").orElseThrow().body(), StandardCharsets.UTF_8)).isEqualTo("1\n");
    }

    @Test
    void conditionalWritesRespectEtags() {
        assertThat(s.createIfAbsent("k", b("v1"), Map.of())).isTrue();
        assertThat(s.createIfAbsent("k", b("v2"), Map.of())).isFalse();
        String etag = s.head("k").orElseThrow().etag();
        assertThat(s.replaceIfMatch("k", b("v3"), Map.of(), "\"wrong\"")).isFalse();
        assertThat(s.replaceIfMatch("k", b("v3"), Map.of(), etag)).isTrue();
    }
}
