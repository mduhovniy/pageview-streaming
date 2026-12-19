package io.pageview.monitoring.store;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

/** Small, single-threaded S3 fixture with conditional writes. */
public class InMemoryObjectStore implements ObjectStore {
    private final Map<String, StoredObject> objects = new TreeMap<>();
    private int version;

    @Override
    public Optional<ObjectInfo> head(String key) {
        return get(key).map(StoredObject::info);
    }

    @Override
    public Optional<StoredObject> get(String key) {
        return Optional.ofNullable(objects.get(key));
    }

    @Override
    public boolean download(String key, Path target) throws IOException {
        var object = objects.get(key);
        if (object == null) {
            return false;
        }
        Files.write(target, object.body());
        return true;
    }

    @Override
    public boolean putIfUnchanged(String key, byte[] body, Map<String, String> metadata, String etag) {
        if (!java.util.Objects.equals(head(key).map(ObjectInfo::etag).orElse(null), etag)) {
            return false;
        }
        write(key, body, metadata);
        return true;
    }

    @Override
    public void put(String key, byte[] body) {
        write(key, body, Map.of());
    }

    private void write(String key, byte[] body, Map<String, String> metadata) {
        var info = new ObjectInfo(Integer.toString(++version), metadata);
        objects.put(key, new StoredObject(info, body));
    }

    @Override
    public List<Listed> list(String prefix) {
        return objects.entrySet().stream().filter(e -> e.getKey().startsWith(prefix))
                .map(e -> new Listed(e.getKey(), e.getValue().info().etag(), e.getValue().body().length, 1))
                .toList();
    }
}
