package io.pageview.monitoring.store;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * The few object operations monitoring needs: listing with ETags, streaming downloads and the conditional writes
 * that keep overlapping refreshes from overwriting each other. Keys are relative to the store's base prefix.
 */
public interface ObjectStore extends AutoCloseable {

    record ObjectInfo(String etag, Map<String, String> metadata) {
    }

    record StoredObject(ObjectInfo info, byte[] body) {
    }

    /** One listed object. {@code lastModified} is in epoch milliseconds. */
    record Listed(String key, String etag, long size, long lastModified) {
    }

    Optional<ObjectInfo> head(String key);

    Optional<StoredObject> get(String key);

    /** Streams the object to {@code target}, which must not exist yet. Returns false if the object is gone. */
    boolean download(String key, Path target) throws IOException;

    /** Create if absent when etag is null, otherwise replace only the version we read. */
    boolean putIfUnchanged(String key, byte[] body, Map<String, String> metadata, String etag);

    /** Unconditional write, for private diagnostics only. */
    void put(String key, byte[] body);

    /** All objects under the prefix, across every listing page, sorted by key. */
    List<Listed> list(String prefix);

    @Override
    default void close() {
    }
}
