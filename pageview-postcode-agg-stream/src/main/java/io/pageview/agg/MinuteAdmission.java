package io.pageview.agg;

import io.pageview.common.OutputLayout;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentSkipListSet;

/**
 * Switch from arrival time to visit time immediately before windowing. A normal timestamp assigner here
 * would discard upstream watermarks, including those advanced by heartbeats filtered out at the source.
 * Flink owns the window contents, firing and cleanup.
 */
final class MinuteAdmission extends AbstractStreamOperator<VisitEvent>
        implements OneInputStreamOperator<VisitEvent, VisitEvent> {

    private final long graceMillis;
    private transient Counter accepted;
    private transient Counter late;
    private transient Counter regressions;
    private transient long watermark;
    private transient ListState<Long> savedWatermark;
    // One subtask. The gauge tracks populated windows by their inclusive final millisecond.
    private transient ConcurrentSkipListSet<Long> pending;
    private transient ListState<Long> savedPending;

    MinuteAdmission(Duration grace) {
        if (grace.isNegative()) {
            throw new IllegalArgumentException("GRACE_SECONDS must be non-negative");
        }
        graceMillis = grace.toMillis();
    }

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        var store = context.getOperatorStateStore();
        savedWatermark = store.getListState(new ListStateDescriptor<>("visit-watermark", Types.LONG));
        savedPending = store.getListState(new ListStateDescriptor<>("pending-minutes", Types.LONG));
        watermark = Long.MIN_VALUE;
        for (long previous : savedWatermark.get()) {
            watermark = Math.max(watermark, previous);
        }
        pending = new ConcurrentSkipListSet<>();
        savedPending.get().forEach(pending::add);
    }

    @Override
    public void snapshotState(StateSnapshotContext context) throws Exception {
        super.snapshotState(context);
        savedWatermark.update(List.of(watermark));
        savedPending.update(new ArrayList<>(pending));
    }

    @Override
    public void open() throws Exception {
        super.open();
        var metrics = getMetricGroup();
        accepted = metrics.counter("accepted_visits");
        late = metrics.counter("late_visits");
        metrics.addGroup("KinesisAnalytics").gauge("VisitLate", (Gauge<Long>) late::getCount);
        regressions = metrics.counter("late_after_close_before_cutoff");
        metrics.addGroup("KinesisAnalytics").gauge("MinuteOverdueMillis",
                (Gauge<Long>) () -> overdueMillis(System.currentTimeMillis()));
        metrics.gauge("open_minutes", (Gauge<Integer>) pending::size);
        metrics.gauge("pending_minute_overdue_ms", (Gauge<Long>) () -> overdueMillis(System.currentTimeMillis()));
    }

    long overdueMillis(long now) {
        Long first = pending.ceiling(Long.MIN_VALUE);
        return first == null ? 0L : Math.max(0L, now - (first + 1 + graceMillis));
    }

    @Override
    public void processElement(StreamRecord<VisitEvent> record) {
        VisitEvent visit = record.getValue();
        long end = OutputLayout.minuteStart(visit.eventMillis) + OutputLayout.MINUTE_MS;
        // A record arrives before the watermark it advances. Check its own arrival time on every visit.
        if (visit.arrivalMillis >= end + graceMillis) {
            late.inc();
            return;
        }
        if (end - 1 <= watermark) {
            // A backwards arrival clock must not reopen a window, including just after a restore.
            late.inc();
            regressions.inc();
            return;
        }
        pending.add(end - 1);
        accepted.inc();
        output.collect(new StreamRecord<>(visit, visit.eventMillis));
    }

    @Override
    public void processWatermark(Watermark mark) throws Exception {
        // Source watermark = highest arrival timestamp - 1. A window fires at end - 1, so shift once.
        long arrivalWatermark = mark.getTimestamp();
        if (arrivalWatermark <= Long.MIN_VALUE + graceMillis) {
            return;
        }
        long next = arrivalWatermark == Long.MAX_VALUE ? Long.MAX_VALUE : arrivalWatermark - graceMillis;
        if (next > watermark) {
            watermark = next;
            super.processWatermark(new Watermark(next));
            pending.headSet(next, true).clear();
        }
    }
}
