package io.pageview.monitoring.snapshot;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.pageview.common.store.InMemoryObjectStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SnapshotPublisherTest {

    private final InMemoryObjectStore store = InMemoryObjectStore.named("publisher-test");

    @AfterEach
    void drop() {
        InMemoryObjectStore.drop("publisher-test");
    }

    private static ObjectNode at(String iso) {
        return new ObjectMapper().createObjectNode().put("generated_at", iso);
    }

    @Test
    void newerReplacesAndOlderIsDiscarded() throws Exception {
        assertThat(SnapshotPublisher.publish(store, at("2026-12-12T10:00:10Z"))).isEqualTo(SnapshotPublisher.Outcome.CREATED);
        assertThat(SnapshotPublisher.publish(store, at("2026-12-12T10:00:25Z"))).isEqualTo(SnapshotPublisher.Outcome.REPLACED);
        assertThat(SnapshotPublisher.publish(store, at("2026-12-12T10:00:20Z")))
                .isEqualTo(SnapshotPublisher.Outcome.DISCARDED_STALE);
        assertThat(SnapshotPublisher.read(store).orElseThrow().get("generated_at").asText()).isEqualTo("2026-12-12T10:00:25Z");
        assertThat(SnapshotPublisher.KEY).doesNotStartWith("raw/").doesNotStartWith("agg/");
    }

    @Test
    void aFailedRecountCannotReplaceTheLastGoodSnapshot() throws Exception {
        SnapshotPublisher.publish(store, at("2026-12-12T10:00:10Z").put("status", "ok"));
        ObjectNode failed = at("2026-12-12T10:00:25Z").put("status", "unknown");
        assertThatThrownBy(() -> SnapshotPublisher.publish(store, failed)).isInstanceOf(IllegalStateException.class);
        assertThat(SnapshotPublisher.read(store).orElseThrow().path("status").asText()).isEqualTo("ok");
    }

    @Test
    void failedWriteKeepsThePreviousSnapshot() throws Exception {
        SnapshotPublisher.publish(store, at("2026-12-12T10:00:10Z"));
        store.failNextWrite(new IllegalStateException("throttled"));
        try {
            SnapshotPublisher.publish(store, at("2026-12-12T10:00:25Z"));
        } catch (IllegalStateException expected) {
            // the caller counts the error
        }
        assertThat(SnapshotPublisher.read(store).orElseThrow().get("generated_at").asText()).isEqualTo("2026-12-12T10:00:10Z");
    }
}
