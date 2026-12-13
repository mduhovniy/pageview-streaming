package io.pageview.common.store;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.pageview.common.stream.SourcePosition;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PublishersTest {

    @TempDir
    Path dir;
    private String memName;

    private ObjectStore store(String kind) {
        if ("memory".equals(kind)) {
            memName = UUID.randomUUID().toString();
            return ObjectStoreSpec.of("memory://" + memName).open();
        }
        return ObjectStoreSpec.of(dir.toUri().toString()).open();
    }

    @AfterEach
    void cleanup() {
        if (memName != null) {
            InMemoryObjectStore.drop(memName);
        }
    }

    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @ParameterizedTest
    @ValueSource(strings = {"memory", "file"})
    void createOnceIsIdempotentAndKeepsTheOriginalOnConflict(String kind) {
        ObjectStore s = store(kind);
        assertThat(Publishers.createOnce(s, "agg/m.ndjson", b("a\n"), 1)).isEqualTo(Publishers.CreateOutcome.CREATED);
        assertThat(Publishers.createOnce(s, "agg/m.ndjson", b("a\n"), 1)).isEqualTo(Publishers.CreateOutcome.IDENTICAL_EXISTS);
        assertThat(Publishers.createOnce(s, "agg/m.ndjson", b("b\n"), 1)).isEqualTo(Publishers.CreateOutcome.CONFLICT);
        assertThat(new String(s.get("agg/m.ndjson").orElseThrow().body(), StandardCharsets.UTF_8)).isEqualTo("a\n");
    }

    private static SourcePosition kafka(long offset) {
        return SourcePosition.kafka("pageviews", 0, offset);
    }

    private static SourcePosition kinesis(String sequence) {
        return new SourcePosition("kinesis:pageviews-test:shardId-000000000000", sequence);
    }

    @ParameterizedTest
    @ValueSource(strings = {"memory", "file"})
    void snapshotNeverRegresses(String kind) {
        ObjectStore s = store(kind);
        assertThat(Publishers.publishSnapshot(s, "raw/h.ndjson", b("1\n"), kafka(10), 1)).isEqualTo(Publishers.SnapshotOutcome.CREATED);
        assertThat(Publishers.publishSnapshot(s, "raw/h.ndjson", b("1\n2\n"), kafka(12), 2)).isEqualTo(Publishers.SnapshotOutcome.REPLACED);
        // A restored job replays an older snapshot: the visible object must not go back.
        assertThat(Publishers.publishSnapshot(s, "raw/h.ndjson", b("1\n"), kafka(10), 1))
                .isEqualTo(Publishers.SnapshotOutcome.SKIPPED_NEWER_EXISTS);
        assertThat(Publishers.publishSnapshot(s, "raw/h.ndjson", b("1\n2\n"), kafka(12), 2)).isEqualTo(Publishers.SnapshotOutcome.IDENTICAL);
        assertThat(new String(s.get("raw/h.ndjson").orElseThrow().body(), StandardCharsets.UTF_8)).isEqualTo("1\n2\n");
        assertThat(s.head("raw/h.ndjson").orElseThrow().metadata())
                .containsEntry(Publishers.META_SOURCE, "kafka:pageviews:0")
                .containsEntry(Publishers.META_MAX_SEQUENCE, "12");
    }

    @ParameterizedTest
    @ValueSource(strings = {"memory", "file"})
    void equalOffsetWithDifferentContentFails(String kind) {
        ObjectStore s = store(kind);
        Publishers.publishSnapshot(s, "raw/h.ndjson", b("1\n"), kafka(10), 1);
        assertThatThrownBy(() -> Publishers.publishSnapshot(s, "raw/h.ndjson", b("X\n"), kafka(10), 1))
                .isInstanceOf(Publishers.SnapshotConflictException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"memory", "file"})
    void kinesisSequencesWiderThan64BitsCompareNumerically(String kind) {
        ObjectStore s = store(kind);
        String nines = "9".repeat(56);       // lexically greater than the next value
        String next = "1" + "0".repeat(56);  // numerically greater, one digit longer, above Long.MAX_VALUE
        assertThat(Publishers.publishSnapshot(s, "raw/h.ndjson", b("1\n"), kinesis(nines), 1))
                .isEqualTo(Publishers.SnapshotOutcome.CREATED);
        assertThat(Publishers.publishSnapshot(s, "raw/h.ndjson", b("1\n2\n"), kinesis(next), 2))
                .isEqualTo(Publishers.SnapshotOutcome.REPLACED);
        assertThat(Publishers.publishSnapshot(s, "raw/h.ndjson", b("1\n"), kinesis(nines), 1))
                .isEqualTo(Publishers.SnapshotOutcome.SKIPPED_NEWER_EXISTS);
        assertThat(s.head("raw/h.ndjson").orElseThrow().metadata()).containsEntry(Publishers.META_MAX_SEQUENCE, next);
    }

    @ParameterizedTest
    @ValueSource(strings = {"memory", "file"})
    void anObjectFromAnotherStreamIsAConflict(String kind) {
        ObjectStore s = store(kind);
        Publishers.publishSnapshot(s, "raw/h.ndjson", b("1\n"), kafka(10), 1);
        assertThatThrownBy(() -> Publishers.publishSnapshot(s, "raw/h.ndjson", b("1\n2\n"), kinesis("5"), 2))
                .isInstanceOf(Publishers.SnapshotConflictException.class)
                .hasMessageContaining("different streams");
        assertThat(new String(s.get("raw/h.ndjson").orElseThrow().body(), StandardCharsets.UTF_8)).isEqualTo("1\n");
    }

    @ParameterizedTest
    @ValueSource(strings = {"memory", "file"})
    void legacyKafkaOffsetMetadataStillGuardsTheObject(String kind) {
        ObjectStore s = store(kind);
        s.createIfAbsent("raw/h.ndjson", b("1\n2\n"), java.util.Map.of(Publishers.META_MAX_OFFSET, "12",
                Publishers.META_SHA256, io.pageview.common.Digests.sha256Hex(b("1\n2\n"))));
        assertThat(Publishers.publishSnapshot(s, "raw/h.ndjson", b("1\n"), kafka(10), 1))
                .isEqualTo(Publishers.SnapshotOutcome.SKIPPED_NEWER_EXISTS);
        assertThat(Publishers.publishSnapshot(s, "raw/h.ndjson", b("1\n2\n3\n"), kafka(13), 3))
                .isEqualTo(Publishers.SnapshotOutcome.REPLACED);
        // A Kinesis writer must not treat a legacy Kafka object as its own.
        s.createIfAbsent("raw/legacy.ndjson", b("1\n"), java.util.Map.of(Publishers.META_MAX_OFFSET, "1"));
        assertThatThrownBy(() -> Publishers.publishSnapshot(s, "raw/legacy.ndjson", b("x\n"), kinesis("2"), 1))
                .isInstanceOf(Publishers.SnapshotConflictException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"memory", "file"})
    void conditionalWritesRespectEtags(String kind) {
        ObjectStore s = store(kind);
        assertThat(s.createIfAbsent("k", b("v1"), java.util.Map.of())).isTrue();
        assertThat(s.createIfAbsent("k", b("v2"), java.util.Map.of())).isFalse();
        String etag = s.head("k").orElseThrow().etag();
        assertThat(s.replaceIfMatch("k", b("v3"), java.util.Map.of(), "\"wrong\"")).isFalse();
        assertThat(s.replaceIfMatch("k", b("v3"), java.util.Map.of(), etag)).isTrue();
        assertThat(s.list("")).containsExactly("k");
    }
}
