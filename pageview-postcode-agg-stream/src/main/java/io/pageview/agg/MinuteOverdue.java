package io.pageview.agg;

import io.pageview.common.OutputLayout;

import java.util.TreeMap;

/**
 * How far closing a minute is overdue on one subtask: the time since the oldest minute this subtask holds visits
 * for, and that is still open, was due (its end plus grace). A minute closes when the watermark reaches its last
 * millisecond. Visits open minutes, watermarks close them, whether or not more visits follow. Zero while no such
 * minute exists, so a healthy grace of any length reads near zero, and a job that never closes its first minute
 * keeps growing.
 *
 * <p>With idleness enabled ({@code idleMillis > 0}) a subtask that received no visit for longer than the idle
 * timeout reports zero, and when visits resume the open minutes start waiting again from that moment. An idle
 * stream leaves its last minute open on purpose and is not overdue. With idleness disabled inputs never go idle,
 * so every gap counts.
 *
 * <p>Updated by the task thread; {@link #millis(long)} may be read from the metrics thread.
 */
final class MinuteOverdue {

    private final long graceMillis;
    private final long idleMillis;
    /** Minute end to the processing time from which closing it is overdue. */
    private final TreeMap<Long, Long> dueAt = new TreeMap<>();
    private long watermark = Long.MIN_VALUE;
    private volatile long lastVisit;
    private volatile long oldestDue = Long.MAX_VALUE;

    MinuteOverdue(long graceMillis, long idleMillis) {
        this.graceMillis = graceMillis;
        this.idleMillis = idleMillis;
    }

    /** A countable visit for {@code eventMillis}, processed at {@code now}. */
    void visit(long eventMillis, long now) {
        if (idle(now)) {
            dueAt.replaceAll((end, due) -> Math.max(due, now));
        }
        lastVisit = now;
        long end = OutputLayout.minuteStart(eventMillis) + OutputLayout.MINUTE_MS;
        if (end - 1 > watermark) { // a late visit never reopens a closed minute
            dueAt.putIfAbsent(end, end + graceMillis);
        }
        update();
    }

    /** The operator's watermark advanced: every minute ending at or before {@code watermark + 1} is closed. */
    void watermark(long watermark) {
        if (watermark <= this.watermark) {
            return;
        }
        this.watermark = watermark;
        while (!dueAt.isEmpty() && dueAt.firstKey() - 1 <= watermark) {
            dueAt.pollFirstEntry();
        }
        update();
    }

    long millis(long now) {
        long due = oldestDue;
        if (due == Long.MAX_VALUE || idle(now)) {
            return 0;
        }
        return Math.max(0, now - due);
    }

    private boolean idle(long now) {
        long last = lastVisit;
        return idleMillis > 0 && last != 0 && now - last > idleMillis;
    }

    private void update() {
        oldestDue = dueAt.isEmpty() ? Long.MAX_VALUE : dueAt.firstEntry().getValue();
    }
}
