package io.pageview.common.store;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Minimal whole-object store with the two conditional writes the publishers rely on.
 * Keys are relative to the store's base prefix.
 */
public interface ObjectStore extends AutoCloseable {

    record ObjectInfo(String etag, Map<String, String> metadata, long size) {
    }

    record StoredObject(ObjectInfo info, byte[] body) {
    }

    Optional<ObjectInfo> head(String key);

    Optional<StoredObject> get(String key);

    /** Creates the object only if no object exists ({@code If-None-Match: *}). Returns false if it exists. */
    boolean createIfAbsent(String key, byte[] body, Map<String, String> metadata);

    /** Replaces the object only if its current ETag matches ({@code If-Match}). Returns false on a mismatch. */
    boolean replaceIfMatch(String key, byte[] body, Map<String, String> metadata, String etag);

    /** Keys under the prefix, sorted. */
    List<String> list(String prefix);

    @Override
    default void close() {
    }
}
