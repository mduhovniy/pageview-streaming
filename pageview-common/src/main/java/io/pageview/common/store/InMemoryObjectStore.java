package io.pageview.common.store;

import io.pageview.common.Digests;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Process-local store for tests. Instances are shared by name so Flink operators opened from a serialised
 * {@link ObjectStoreSpec} see the same data as the test.
 */
public final class InMemoryObjectStore implements ObjectStore {

    private static final Map<String, InMemoryObjectStore> REGISTRY = new ConcurrentHashMap<>();

    private final TreeMap<String, ObjectStore.StoredObject> objects = new TreeMap<>();
    private final AtomicInteger writes = new AtomicInteger();
    private volatile RuntimeException failNextWrite;

    public static InMemoryObjectStore named(String name) {
        return REGISTRY.computeIfAbsent(name, n -> new InMemoryObjectStore());
    }

    public static void drop(String name) {
        REGISTRY.remove(name);
    }

    /** Makes the next write throw after nothing is stored. For failure tests. */
    public void failNextWrite(RuntimeException e) {
        this.failNextWrite = e;
    }

    public int writeCount() {
        return writes.get();
    }

    @Override
    public synchronized Optional<ObjectInfo> head(String key) {
        return Optional.ofNullable(objects.get(key)).map(StoredObject::info);
    }

    @Override
    public synchronized Optional<StoredObject> get(String key) {
        return Optional.ofNullable(objects.get(key)).map(o -> new StoredObject(o.info(), o.body().clone()));
    }

    @Override
    public synchronized boolean createIfAbsent(String key, byte[] body, Map<String, String> metadata) {
        maybeFail();
        if (objects.containsKey(key)) {
            return false;
        }
        store(key, body, metadata);
        return true;
    }

    @Override
    public synchronized boolean replaceIfMatch(String key, byte[] body, Map<String, String> metadata, String etag) {
        maybeFail();
        StoredObject current = objects.get(key);
        if (current == null || !current.info().etag().equals(etag)) {
            return false;
        }
        store(key, body, metadata);
        return true;
    }

    @Override
    public synchronized List<String> list(String prefix) {
        List<String> keys = new ArrayList<>();
        for (String k : objects.tailMap(prefix, true).keySet()) {
            if (!k.startsWith(prefix)) {
                break;
            }
            keys.add(k);
        }
        return keys;
    }

    private void maybeFail() {
        RuntimeException e = failNextWrite;
        if (e != null) {
            failNextWrite = null;
            throw e;
        }
    }

    private void store(String key, byte[] body, Map<String, String> metadata) {
        writes.incrementAndGet();
        String etag = "\"" + Digests.sha256Hex(body).substring(0, 32) + "-" + writes.get() + "\"";
        objects.put(key, new StoredObject(new ObjectInfo(etag, Map.copyOf(metadata), body.length), body.clone()));
    }
}
