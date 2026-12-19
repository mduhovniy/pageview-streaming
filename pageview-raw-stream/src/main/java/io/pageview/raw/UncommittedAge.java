package io.pageview.raw;

import java.util.TreeMap;

/**
 * How long the oldest archived record has waited for its part to be committed. Records received before checkpoint
 * {@code n} are committed when {@code n} completes. Zero while nothing waits, so an idle job never alarms, and it
 * keeps growing when the first commit of a fresh job never happens.
 *
 * <p>Updated by the task thread; {@link #millis(long)} may be read from the metrics thread.
 */
final class UncommittedAge {

    /** Checkpoint ID to the arrival time of the first record it covers. */
    private final TreeMap<Long, Long> pending = new TreeMap<>();
    private volatile long openSince;
    private volatile long oldestPending;

    /** A record arrived at {@code now}. */
    void record(long now) {
        if (openSince == 0) {
            openSince = now;
        }
    }

    /** Checkpoint {@code id} takes every record received so far. */
    void snapshot(long id) {
        if (openSince != 0) {
            pending.put(id, openSince);
            openSince = 0;
            update();
        }
    }

    /** Checkpoint {@code id} completed: its parts and those of every earlier checkpoint are committed. */
    void committed(long id) {
        pending.headMap(id, true).clear();
        update();
    }

    long millis(long now) {
        long oldest = Math.min(positive(openSince), positive(oldestPending));
        return oldest == Long.MAX_VALUE ? 0 : Math.max(0, now - oldest);
    }

    private void update() {
        oldestPending = pending.isEmpty() ? 0 : pending.firstEntry().getValue();
    }

    private static long positive(long v) {
        return v == 0 ? Long.MAX_VALUE : v;
    }
}
