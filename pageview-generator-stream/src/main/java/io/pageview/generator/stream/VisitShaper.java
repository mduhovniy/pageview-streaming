package io.pageview.generator.stream;

import io.pageview.common.traffic.PostcodeCatalogue;
import io.pageview.common.traffic.SyntheticTraffic;
import io.pageview.common.traffic.TrafficConfig;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.TimerService;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.List;

/**
 * Turns the rate-limited sequence numbers into visits, delayed visits, duplicates and progress records.
 *
 * <ul>
 *   <li>Each index becomes a visit at its checkpointed time. Its id, postcode, page, user and anomaly flags
 *       depend only on the seed, the run salt (kept in state) and the index.</li>
 *   <li>A late visit is held in checkpointed state and released by a processing-time timer at its visit time plus
 *       {@code LATE_DELAY_MINUTES}, with its original timestamp. The source is never blocked.</li>
 *   <li>A duplicate is released together with its original: same id, same bytes, same timestamp.</li>
 *   <li>A progress record goes out whenever no business record left in the last second.</li>
 * </ul>
 *
 * <p>Single key, parallelism one. Delivery is at least once; both consumers deduplicate by event id.
 */
public class VisitShaper extends KeyedProcessFunction<Integer, Long, OutgoingRecord>
        implements CheckpointListener, CheckpointedFunction {
    private final long leadMillis;
    private transient VisitSchedule schedule;
    private transient volatile long lastCompleted;

    @Override
    public void notifyCheckpointComplete(long checkpointId) {
        lastCompleted = Math.max(lastCompleted, checkpointId);
        schedule.complete(checkpointId);
    }

    @Override
    public void notifyCheckpointAborted(long checkpointId) {
        schedule.abort(checkpointId);
    }

    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
        schedule = new VisitSchedule(context);
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        schedule.snapshot(context.getCheckpointId());
    }

    static final long HEARTBEAT_MS = 1000L;

    private final TrafficConfig config;
    private final int probeGrace;
    private transient ValueState<Long> probeDeadline;
    private transient ValueState<Long> probeStart;
    private transient volatile long probeMinuteSeconds;

    private transient SyntheticTraffic traffic;
    private transient ValueState<Long> salt;
    private transient MapState<Long, List<OutgoingRecord>> pending;
    private transient ValueState<Long> pendingCount;
    private transient ValueState<Long> nextHeartbeat;
    private transient long lastBusinessMillis;
    private transient volatile long pendingMirror;

    private transient Counter visits;
    private transient Counter delaysScheduled;
    private transient Counter delayedReleased;
    private transient Counter duplicates;
    private transient Counter progress;
    private transient Counter businessRecords;

    VisitShaper(TrafficConfig config, int probeGrace, long leadMillis) {
        this.leadMillis = leadMillis;
        if (probeGrace < -1 || probeGrace > 3600) {
            throw new IllegalArgumentException("probe grace must be disabled or between 0 and 3600 seconds");
        }
        this.config = config;
        this.probeGrace = probeGrace;
    }

    @Override
    public void open(OpenContext openContext) {
        traffic = new SyntheticTraffic(config, PostcodeCatalogue.standard());
        var rc = getRuntimeContext();
        probeDeadline = rc.getState(new ValueStateDescriptor<>("probe-deadline", Types.LONG));
        probeStart = rc.getState(new ValueStateDescriptor<>("probe-start", Types.LONG));
        salt = rc.getState(new ValueStateDescriptor<>("run-salt", Types.LONG));
        pending = rc.getMapState(new MapStateDescriptor<>("pending-visits", Types.LONG,
                Types.LIST(TypeInformation.of(OutgoingRecord.class))));
        pendingCount = rc.getState(new ValueStateDescriptor<>("pending-count", Types.LONG));
        nextHeartbeat = rc.getState(new ValueStateDescriptor<>("next-heartbeat", Types.LONG));
        var g = rc.getMetricGroup();
        var cloud = g.addGroup("KinesisAnalytics");
        cloud.gauge("LastCompletedCheckpoint", (Gauge<Long>) () -> lastCompleted);
        if (probeGrace >= 0) {
            cloud.gauge("ProbeMinute", (Gauge<Long>) () -> probeMinuteSeconds);
        }
        visits = g.counter("generator_visits");
        delaysScheduled = g.counter("generator_delays_scheduled");
        delayedReleased = g.counter("generator_delayed_released");
        duplicates = g.counter("generator_duplicates_injected");
        progress = g.counter("generator_progress_records");
        businessRecords = g.counter("generator_business_records");
        g.gauge("generator_pending_delayed", (Gauge<Long>) () -> pendingMirror);
        g.gauge("generator_requested_tps", (Gauge<Integer>) config::tps);
        g.gauge("generator_late_percent_milli", (Gauge<Long>) () -> Math.round(config.latePercent() * 1000));
        g.gauge("generator_duplicate_percent_milli", (Gauge<Long>) () -> Math.round(config.duplicatePercent() * 1000));
        g.gauge("generator_late_delay_minutes", (Gauge<Integer>) config::lateDelayMinutes);
    }

    @Override
    public void processElement(Long index, Context ctx, Collector<OutgoingRecord> out) throws Exception {
        long now = ctx.timerService().currentProcessingTime();
        armHeartbeat(ctx, now);
        if (salt.value() == null) {
            salt.update(new SecureRandom().nextLong());
        }
        if (leadMillis > 0) {
            long due = now + leadMillis;
            schedule.add(index, due);
            ctx.timerService().registerProcessingTimeTimer(due);
        } else {
            // A local test harness without checkpoints has no replay boundary.
            shape(index, now, ctx.timerService(), out);
        }
    }

    private void shape(long index, long planned, TimerService timers, Collector<OutgoingRecord> out) throws Exception {
        long now = timers.currentProcessingTime();
        if (probeGrace >= 0 && preparingProbe(planned, out)) {
            return;
        }
        SyntheticTraffic.Planned p = traffic.plan(salt.value(), index);
        long ts = Math.floorDiv(planned, 1000L);
        OutgoingRecord visit = OutgoingRecord.visit(p.eventId().toString(), p.userId(), ts, p.value(ts));
        visits.inc();
        if (p.duplicate()) {
            duplicates.inc();
        }
        if (p.late()) {
            long releaseAt = ts * 1000L + config.lateDelayMinutes() * 60_000L;
            List<OutgoingRecord> batch = pending.get(releaseAt);
            if (batch == null) {
                batch = new ArrayList<>();
                timers.registerProcessingTimeTimer(releaseAt);
            }
            batch.add(visit);
            if (p.duplicate()) {
                batch.add(visit.copy());
            }
            pending.put(releaseAt, batch);
            addPending(p.duplicate() ? 2 : 1);
            delaysScheduled.inc();
            return;
        }
        emit(visit, out, now);
        if (p.duplicate()) {
            emit(visit.copy(), out, now);
        }
    }

    /**
     * Reserve the first event minute for the local and AWS acceptance checks. Choose the minute whose cutoff
     * is approaching, even with an hour of grace. A short margin keeps normal sink batching away
     * from the deadline. Heartbeats continue while the job waits for the cutoff.
     */
    private boolean preparingProbe(long now, Collector<OutgoingRecord> out) throws Exception {
        Long deadline = probeDeadline.value();
        if (deadline == null) {
            long grace = probeGrace * 1000L;
            long start = Math.floorDiv(now - grace, 60_000L) * 60_000L;
            deadline = start + 60_000L + grace;
            if (deadline - now < 20_000L) {
                return true;
            }
            for (int i = 1; i <= 4; i++) {
                OutgoingRecord record = probeVisit(start, i);
                emit(record, out, now);
                if (i == 1) {
                    emit(record.copy(), out, now);
                }
            }
            probeStart.update(start);
            probeDeadline.update(deadline);
            probeMinuteSeconds = start / 1000L;
            return true;
        }
        // Older savepoints contain only the signed deadline. Restore those with their original grace.
        if (probeMinuteSeconds == 0) {
            Long start = probeStart.value();
            if (start == null) {
                start = Math.abs(deadline) - 60_000L - probeGrace * 1000L;
                probeStart.update(start);
            }
            probeMinuteSeconds = start / 1000L;
        }
        if (deadline < 0L) {
            return false;
        }
        long start = probeMinuteSeconds * 1000L;
        long cutoff = start + 60_000L + probeGrace * 1000L;
        if (now < cutoff + 2_000L) {
            return true;
        }
        emit(probeVisit(start, 5), out, now);
        probeDeadline.update(-cutoff);
        return false;
    }

    private OutgoingRecord probeVisit(long start, int ordinal) {
        SyntheticTraffic.Planned p = traffic.probeVisit(start, ordinal);
        long ts = Math.floorDiv(start, 1000L);
        return OutgoingRecord.visit(p.eventId().toString(), p.userId(), ts, p.value(ts));
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<OutgoingRecord> out) throws Exception {
        long now = ctx.timerService().currentProcessingTime();
        // A late checkpoint can miss a timer. Heartbeats also drain newly committed visits.
        var ready = schedule.poll(now);
        while (ready != null) {
            shape(ready.f0, ready.f1, ctx.timerService(), out);
            ready = schedule.poll(now);
        }
        List<OutgoingRecord> due = pending.get(timestamp);
        if (due != null) {
            pending.remove(timestamp);
            addPending(-due.size());
            for (OutgoingRecord r : due) {
                emit(r, out, now);
            }
            delayedReleased.inc(due.size());
        }
        Long beat = nextHeartbeat.value();
        if (beat != null && beat == timestamp) {
            if (now - lastBusinessMillis >= HEARTBEAT_MS) {
                out.collect(OutgoingRecord.progressRecord());
                progress.inc();
            }
            // After a restore the stored beat is in the past: continue from now instead of replaying missed beats.
            long next = Math.max(timestamp, now) + HEARTBEAT_MS;
            nextHeartbeat.update(next);
            ctx.timerService().registerProcessingTimeTimer(next);
        }
    }

    private void armHeartbeat(Context ctx, long now) throws Exception {
        if (nextHeartbeat.value() == null) {
            long first = now + HEARTBEAT_MS;
            nextHeartbeat.update(first);
            ctx.timerService().registerProcessingTimeTimer(first);
        } else if (pendingMirror == 0 && pendingCount.value() != null) {
            pendingMirror = pendingCount.value();
        }
    }

    private void emit(OutgoingRecord r, Collector<OutgoingRecord> out, long now) {
        out.collect(r);
        businessRecords.inc();
        lastBusinessMillis = now;
    }

    private void addPending(long delta) throws Exception {
        Long n = pendingCount.value();
        long next = Math.max(0, (n == null ? 0 : n) + delta);
        pendingCount.update(next);
        pendingMirror = next;
    }
}
