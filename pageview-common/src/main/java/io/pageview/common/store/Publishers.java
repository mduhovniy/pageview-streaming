package io.pageview.common.store;

import io.pageview.common.Digests;

import java.util.Map;
import java.util.Optional;

/**
 * Idempotent publication rules. A PUT can complete before Flink's next checkpoint, so a restored job may
 * publish the same key again. These rules make that replay harmless and never let a visible object regress.
 */
public final class Publishers {

    public static final String META_SHA256 = "sha256";
    public static final String META_MAX_OFFSET = "max-offset";
    public static final String META_RECORDS = "records";

    private static final int MAX_ATTEMPTS = 5;

    private Publishers() {
    }

    public enum CreateOutcome { CREATED, IDENTICAL_EXISTS, CONFLICT }

    public enum SnapshotOutcome { CREATED, REPLACED, IDENTICAL, SKIPPED_NEWER_EXISTS }

    /** Thrown when two different snapshots claim the same highest offset. The job should fail. */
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
     * Replace a growing snapshot, such as the current raw hour. The object metadata records the highest
     * source offset it contains:
     * <ul>
     *   <li>an existing object with a higher offset is newer: skip, so the visible object never regresses;</li>
     *   <li>the same offset and digest is an identical retry: accept;</li>
     *   <li>the same offset with different content is a conflict: throw;</li>
     *   <li>otherwise replace, guarded by the ETag that was read. Re-read on a conditional conflict.</li>
     * </ul>
     */
    public static SnapshotOutcome publishSnapshot(ObjectStore store, String key, byte[] body,
                                                  long maxOffset, long records) {
        String digest = Digests.sha256Hex(body);
        Map<String, String> meta = Map.of(
                META_SHA256, digest,
                META_MAX_OFFSET, Long.toString(maxOffset),
                META_RECORDS, Long.toString(records));
        for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
            Optional<ObjectStore.ObjectInfo> existing = store.head(key);
            if (existing.isEmpty()) {
                if (store.createIfAbsent(key, body, meta)) {
                    return SnapshotOutcome.CREATED;
                }
                continue;
            }
            ObjectStore.ObjectInfo info = existing.get();
            long existingOffset = parseOffset(info.metadata().get(META_MAX_OFFSET));
            if (existingOffset > maxOffset) {
                return SnapshotOutcome.SKIPPED_NEWER_EXISTS;
            }
            if (existingOffset == maxOffset) {
                if (digest.equals(info.metadata().get(META_SHA256))) {
                    return SnapshotOutcome.IDENTICAL;
                }
                throw new SnapshotConflictException("Snapshot conflict for " + key + " at offset " + maxOffset);
            }
            if (store.replaceIfMatch(key, body, meta, info.etag())) {
                return SnapshotOutcome.REPLACED;
            }
        }
        throw new IllegalStateException("Could not publish " + key + " after " + MAX_ATTEMPTS + " conditional attempts");
    }

    private static long parseOffset(String value) {
        if (value == null) {
            return Long.MIN_VALUE;
        }
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException e) {
            return Long.MIN_VALUE;
        }
    }
}
