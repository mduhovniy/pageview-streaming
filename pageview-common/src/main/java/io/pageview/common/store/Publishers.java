package io.pageview.common.store;

import io.pageview.common.Digests;
import io.pageview.common.stream.SourcePosition;

import java.util.Map;
import java.util.Optional;

/**
 * Idempotent publication rules. A PUT can complete before Flink's next checkpoint, so a restored job may
 * publish the same key again. These rules make that replay harmless and never let a visible object regress.
 */
public final class Publishers {

    public static final String META_SHA256 = "sha256";
    /** Stream label of the snapshot's positions, for example {@code kafka:pageviews:0}. */
    public static final String META_SOURCE = "source";
    /** Highest included position in that stream, as a decimal string of any width. */
    public static final String META_MAX_SEQUENCE = "max-sequence";
    public static final String META_RECORDS = "records";

    private static final int MAX_ATTEMPTS = 5;

    private Publishers() {
    }

    public enum CreateOutcome { CREATED, IDENTICAL_EXISTS, CONFLICT }

    public enum SnapshotOutcome { CREATED, REPLACED, IDENTICAL, SKIPPED_NEWER_EXISTS }

    /** Thrown when two different snapshots claim the same highest position, or positions span streams. */
    public static final class SnapshotConflictException extends RuntimeException {
        public SnapshotConflictException(String message) {
            super(message);
        }
    }

    /**
     * Create-only publication for a deterministic key, such as one aggregate minute. An identical replay
     * succeeds. A different body leaves the original in place and returns {@link CreateOutcome#CONFLICT}.
     */
    public static CreateOutcome createOnce(ObjectStore store, String key, byte[] body, long records) {
        String digest = Digests.sha256Hex(body);
        Map<String, String> meta = Map.of(META_SHA256, digest, META_RECORDS, Long.toString(records));
        if (store.createIfAbsent(key, body, meta)) {
            return CreateOutcome.CREATED;
        }
        Optional<ObjectStore.StoredObject> existing = store.get(key);
        if (existing.isPresent() && Digests.sha256Hex(existing.get().body()).equals(digest)) {
            return CreateOutcome.IDENTICAL_EXISTS;
        }
        return CreateOutcome.CONFLICT;
    }

    /**
     * Replace a growing snapshot, such as the current raw hour. The object metadata records the stream and the
     * highest source position it contains:
     * <ul>
     *   <li>an existing object with a higher position is newer: skip, so the visible object never regresses;</li>
     *   <li>the same position and digest is an identical retry: accept;</li>
     *   <li>the same position with different content is a conflict: throw;</li>
     *   <li>an existing object from another stream is a conflict: throw (switching transports needs a fresh prefix);</li>
     *   <li>otherwise replace, guarded by the ETag that was read. Re-read on a conditional conflict.</li>
     * </ul>
     */
    public static SnapshotOutcome publishSnapshot(ObjectStore store, String key, byte[] body,
                                                  SourcePosition maxPosition, long records) {
        Map<String, String> meta = snapshotMetadata(body, maxPosition, records);
        for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
            Optional<ObjectStore.ObjectInfo> existing = store.head(key);
            if (existing.isEmpty()) {
                if (store.createIfAbsent(key, body, meta)) {
                    return SnapshotOutcome.CREATED;
                }
                continue;
            }
            ObjectStore.ObjectInfo info = existing.get();
            Optional<SourcePosition> stored = storedPosition(info.metadata());
            int order;
            try {
                order = stored.map(p -> p.compareTo(maxPosition)).orElse(-1);
            } catch (SourcePosition.CrossStreamException e) {
                throw new SnapshotConflictException("Snapshot conflict for " + key + ": " + e.getMessage());
            }
            if (order > 0) {
                return SnapshotOutcome.SKIPPED_NEWER_EXISTS;
            }
            if (order == 0) {
                if (meta.get(META_SHA256).equals(info.metadata().get(META_SHA256))) {
                    return SnapshotOutcome.IDENTICAL;
                }
                throw new SnapshotConflictException("Snapshot conflict for " + key + " at " + maxPosition);
            }
            if (store.replaceIfMatch(key, body, meta, info.etag())) {
                return SnapshotOutcome.REPLACED;
            }
        }
        throw new IllegalStateException("Could not publish " + key + " after " + MAX_ATTEMPTS + " conditional attempts");
    }

    /** Both scheduled snapshots and late appends must leave the next writer the same recovery information. */
    public static Map<String, String> snapshotMetadata(byte[] body, SourcePosition position, long records) {
        return Map.of(META_SHA256, Digests.sha256Hex(body),
                META_SOURCE, position.stream(),
                META_MAX_SEQUENCE, position.sequence(),
                META_RECORDS, Long.toString(records));
    }

    /** Position recorded on an existing snapshot. Missing or unreadable metadata yields empty (treated as oldest). */
    public static Optional<SourcePosition> storedPosition(Map<String, String> metadata) {
        try {
            String source = metadata.get(META_SOURCE);
            String sequence = metadata.get(META_MAX_SEQUENCE);
            return source == null || sequence == null ? Optional.empty() : Optional.of(new SourcePosition(source, sequence));
        } catch (IllegalArgumentException e) {
            return Optional.empty();
        }
    }
}
