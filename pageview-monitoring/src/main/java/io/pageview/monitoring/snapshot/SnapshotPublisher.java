package io.pageview.monitoring.snapshot;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.pageview.monitoring.store.ObjectStore;

import java.util.Map;

/**
 * Publishes {@code monitor/latest.json}. Two refreshes can overlap, so a write must be newer than the visible
 * snapshot and is guarded by the ETag that was read. A failed or incomplete refresh never replaces the previous
 * good snapshot.
 */
public final class SnapshotPublisher {

    public static final String KEY = "monitor/latest.json";
    static final String META_GENERATED = "generated-at";

    public enum Outcome { CREATED, REPLACED, DISCARDED_STALE }

    private SnapshotPublisher() {
    }

    public static Outcome publish(ObjectStore store, ObjectNode snapshot) throws Exception {
        byte[] body = SnapshotBuilder.toBytes(snapshot);
        String generated = snapshot.path("generated_at").asText();
        Map<String, String> meta = Map.of(META_GENERATED, generated);
        for (int attempt = 0; attempt < 5; attempt++) {
            var existing = store.head(KEY);
            String visible = existing.map(info -> info.metadata().get(META_GENERATED)).orElse("");
            if (visible.compareTo(generated) > 0) {
                return Outcome.DISCARDED_STALE;
            }
            String etag = existing.map(ObjectStore.ObjectInfo::etag).orElse(null);
            if (store.putIfUnchanged(KEY, body, meta, etag)) {
                return existing.isEmpty() ? Outcome.CREATED : Outcome.REPLACED;
            }
        }
        throw new IllegalStateException("snapshot publication kept conflicting");
    }
}
