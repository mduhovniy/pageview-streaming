package io.pageview.monitoring.snapshot;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.pageview.monitoring.store.InMemoryObjectStore;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class SnapshotPublisherTest {

    private final InMemoryObjectStore store = new InMemoryObjectStore();

    private static ObjectNode at(String iso) {
        return new ObjectMapper().createObjectNode().put("generated_at", iso);
    }

    @Test
    void newerReplacesAndOlderIsDiscarded() throws Exception {
        assertThat(SnapshotPublisher.publish(store, at("2026-12-12T10:00:10Z"))).isEqualTo(SnapshotPublisher.Outcome.CREATED);
        assertThat(SnapshotPublisher.publish(store, at("2026-12-12T10:00:25Z"))).isEqualTo(SnapshotPublisher.Outcome.REPLACED);
        assertThat(SnapshotPublisher.publish(store, at("2026-12-12T10:00:20Z")))
                .isEqualTo(SnapshotPublisher.Outcome.DISCARDED_STALE);
        assertThat(store.head(SnapshotPublisher.KEY).orElseThrow().metadata().get("generated-at")).isEqualTo("2026-12-12T10:00:25Z");
        assertThat(SnapshotPublisher.KEY).doesNotStartWith("raw/").doesNotStartWith("agg/");
    }
}
