package io.pageview.common.store;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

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

    @ParameterizedTest
    @ValueSource(strings = {"memory", "file"})
    void snapshotNeverRegresses(String kind) {
        ObjectStore s = store(kind);
        assertThat(Publishers.publishSnapshot(s, "raw/h.ndjson", b("1\n"), 10, 1)).isEqualTo(Publishers.SnapshotOutcome.CREATED);
        assertThat(Publishers.publishSnapshot(s, "raw/h.ndjson", b("1\n2\n"), 12, 2)).isEqualTo(Publishers.SnapshotOutcome.REPLACED);
        // A restored job replays an older snapshot: the visible object must not go back.
        assertThat(Publishers.publishSnapshot(s, "raw/h.ndjson", b("1\n"), 10, 1))
                .isEqualTo(Publishers.SnapshotOutcome.SKIPPED_NEWER_EXISTS);
        assertThat(Publishers.publishSnapshot(s, "raw/h.ndjson", b("1\n2\n"), 12, 2)).isEqualTo(Publishers.SnapshotOutcome.IDENTICAL);
        assertThat(new String(s.get("raw/h.ndjson").orElseThrow().body(), StandardCharsets.UTF_8)).isEqualTo("1\n2\n");
        assertThat(s.head("raw/h.ndjson").orElseThrow().metadata()).containsEntry(Publishers.META_MAX_OFFSET, "12");
    }

    @ParameterizedTest
    @ValueSource(strings = {"memory", "file"})
    void equalOffsetWithDifferentContentFails(String kind) {
        ObjectStore s = store(kind);
        Publishers.publishSnapshot(s, "raw/h.ndjson", b("1\n"), 10, 1);
        assertThatThrownBy(() -> Publishers.publishSnapshot(s, "raw/h.ndjson", b("X\n"), 10, 1))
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
