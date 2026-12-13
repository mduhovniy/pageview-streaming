package io.pageview.monitoring.snapshot;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.pageview.common.store.ObjectStore;

import java.util.Map;
import java.util.Optional;

/**
 * Publishes {@code monitor/latest.json}, outside the {@code raw/} and {@code agg/} trigger prefixes. Notifications can
 * repeat or arrive out of order and two computations can overlap, so a write must be newer than the visible snapshot
 * and is guarded by the ETag that was read. A failed computation never replaces the previous good snapshot.
 */
public final class SnapshotPublisher {

    public static final String KEY = "monitor/latest.json";
    static final String META_GENERATED = "generated-at";
    private static final ObjectMapper MAPPER = new ObjectMapper();

    public enum Outcome { CREATED, REPLACED, DISCARDED_STALE }

    private SnapshotPublisher() {
    }

    public static Outcome publish(ObjectStore store, ObjectNode snapshot) throws Exception {
        if ("unknown".equals(snapshot.path("status").asText())) {
            // A failed recount should raise a Lambda error and leave the last good result intact.
            throw new IllegalStateException("snapshot inputs unavailable");
        }
        byte[] body = SnapshotBuilder.toBytes(snapshot);
        String generated = snapshot.path("generated_at").asText();
        Map<String, String> meta = Map.of(META_GENERATED, generated);
        for (int attempt = 0; attempt < 5; attempt++) {
            Optional<ObjectStore.ObjectInfo> existing = store.head(KEY);
            if (existing.isEmpty()) {
                if (store.createIfAbsent(KEY, body, meta)) {
                    return Outcome.CREATED;
                }
                continue;
            }
            String visible = existing.get().metadata().get(META_GENERATED);
            // ISO-8601 UTC at second precision sorts chronologically as text.
            if (visible != null && visible.compareTo(generated) > 0) {
                return Outcome.DISCARDED_STALE;
            }
            if (store.replaceIfMatch(KEY, body, meta, existing.get().etag())) {
                return Outcome.REPLACED;
            }
        }
        throw new IllegalStateException("snapshot publication kept conflicting");
    }

    /** The visible snapshot, if any. */
    public static Optional<JsonNode> read(ObjectStore store) throws Exception {
        Optional<ObjectStore.StoredObject> o = store.get(KEY);
        return o.isEmpty() ? Optional.empty() : Optional.of(MAPPER.readTree(o.get().body()));
    }
}
