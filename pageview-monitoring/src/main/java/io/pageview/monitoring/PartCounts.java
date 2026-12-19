package io.pageview.monitoring;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.pageview.monitoring.store.ObjectStore;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/** A private cache of minute and postcode counts per immutable Flink part. */
final class PartCounts {
    static final String KEY = "monitor/part-counts.json";
    private static final ObjectMapper JSON = new ObjectMapper();

    record Part(String etag, Map<Long, Map<String, Long>> counts) {}
    private record Cache(int schema, Map<String, Part> parts) {}

    private final Map<String, Part> parts;
    private final String etag;
    private boolean changed;

    private PartCounts(Map<String, Part> parts, String etag) {
        this.parts = parts;
        this.etag = etag;
    }

    static PartCounts load(ObjectStore store) {
        var object = store.get(KEY);
        if (object.isEmpty()) {
            return new PartCounts(new HashMap<>(), null);
        }
        String etag = object.get().info().etag();
        try {
            var cache = JSON.readValue(object.get().body(), Cache.class);
            if (cache != null && cache.schema() == 1 && cache.parts() != null) {
                return new PartCounts(cache.parts(), etag);
            }
        } catch (IOException e) {
            LoggerFactory.getLogger(PartCounts.class).warn("Rebuilding unreadable part cache", e);
        }
        return new PartCounts(new HashMap<>(), etag);
    }

    Part get(String key, String etag) {
        Part part = parts.get(key);
        return part != null && etag.equals(part.etag()) ? part : null;
    }

    void put(String key, Part part) {
        parts.put(key, part);
        changed = true;
    }

    void retainOnly(Set<String> keys) {
        changed |= parts.keySet().retainAll(keys);
    }

    boolean save(ObjectStore store) throws IOException {
        return !changed || store.putIfUnchanged(KEY, JSON.writeValueAsBytes(new Cache(1, parts)), Map.of(), etag);
    }
}
