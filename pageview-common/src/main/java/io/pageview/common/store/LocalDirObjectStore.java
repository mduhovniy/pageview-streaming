package io.pageview.common.store;

import io.pageview.common.Digests;

import java.io.IOException;
import java.io.Reader;
import java.io.UncheckedIOException;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.stream.Stream;

/**
 * Directory-backed store for tests and file-system demos. Conditional writes are serialised within one JVM.
 * Metadata lives in a sidecar file under {@code .meta/}; the visible file is replaced atomically.
 */
public final class LocalDirObjectStore implements ObjectStore {

    private static final Object LOCK = new Object();
    private static final String META_DIR = ".meta";

    private final Path root;

    public LocalDirObjectStore(Path root) {
        this.root = root;
    }

    @Override
    public Optional<ObjectInfo> head(String key) {
        synchronized (LOCK) {
            return read(key).map(StoredObject::info);
        }
    }

    @Override
    public Optional<StoredObject> get(String key) {
        synchronized (LOCK) {
            return read(key);
        }
    }

    @Override
    public boolean createIfAbsent(String key, byte[] body, Map<String, String> metadata) {
        synchronized (LOCK) {
            if (Files.exists(file(key))) {
                return false;
            }
            write(key, body, metadata);
            return true;
        }
    }

    @Override
    public boolean replaceIfMatch(String key, byte[] body, Map<String, String> metadata, String etag) {
        synchronized (LOCK) {
            Optional<StoredObject> current = read(key);
            if (current.isEmpty() || !current.get().info().etag().equals(etag)) {
                return false;
            }
            write(key, body, metadata);
            return true;
        }
    }

    @Override
    public List<String> list(String prefix) {
        if (!Files.isDirectory(root)) {
            return List.of();
        }
        try (Stream<Path> files = Files.walk(root)) {
            return files.filter(Files::isRegularFile)
                    .map(p -> root.relativize(p).toString().replace('\\', '/'))
                    .filter(k -> !k.startsWith(META_DIR + "/") && !k.contains("/.tmp-") && k.startsWith(prefix))
                    .sorted()
                    .toList();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private Path file(String key) {
        Path p = root.resolve(key).normalize();
        if (!p.startsWith(root)) {
            throw new IllegalArgumentException("Key escapes store root: " + key);
        }
        return p;
    }

    private Path metaFile(String key) {
        return root.resolve(META_DIR).resolve(key + ".properties").normalize();
    }

    private Optional<StoredObject> read(String key) {
        Path f = file(key);
        if (!Files.exists(f)) {
            return Optional.empty();
        }
        try {
            byte[] body = Files.readAllBytes(f);
            Map<String, String> meta = new HashMap<>();
            Path m = metaFile(key);
            if (Files.exists(m)) {
                Properties props = new Properties();
                try (Reader r = Files.newBufferedReader(m, StandardCharsets.UTF_8)) {
                    props.load(r);
                }
                props.stringPropertyNames().forEach(n -> meta.put(n, props.getProperty(n)));
            }
            return Optional.of(new StoredObject(new ObjectInfo(etagOf(body), meta, body.length), body));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void write(String key, byte[] body, Map<String, String> metadata) {
        try {
            Path f = file(key);
            Files.createDirectories(f.getParent());
            Path m = metaFile(key);
            Files.createDirectories(m.getParent());
            Properties props = new Properties();
            props.putAll(metadata);
            Path tmpMeta = Files.createTempFile(m.getParent(), ".tmp-", ".properties");
            try (Writer w = Files.newBufferedWriter(tmpMeta, StandardCharsets.UTF_8)) {
                props.store(w, null);
            }
            Files.move(tmpMeta, m, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            Path tmp = Files.createTempFile(f.getParent(), ".tmp-", ".part");
            Files.write(tmp, body);
            Files.move(tmp, f, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static String etagOf(byte[] body) {
        return "\"" + Digests.sha256Hex(body).substring(0, 32) + "\"";
    }
}
