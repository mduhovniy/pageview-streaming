package io.pageview.generator.stream;

import io.pageview.common.OutputLayout;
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
 * Schedule visits before delivery so replay uses the same timestamps. Delayed visits and their
 * duplicates wait together in Flink state. Heartbeats keep the readers' clocks moving meanwhile.
 */
public class VisitShaper extends KeyedProcessFunction<Integer, Long, OutgoingRecord>
        implements CheckpointListener, CheckpointedFunction {

    private static final long HEARTBEAT_MS = 1000L;
    private static final long PROBE_MARGIN_MS = 20_000L;
    private static final long LATE_PROBE_MS = 2_000L;
    // The queue normally holds the lead (20 s) of visits. Its cap is two minutes of visits, at least 20,000.
    private static final int MIN_SCHEDULE_CAPACITY = 20_000;
    private static final int SCHEDULE_SECONDS = 120;

    private final TrafficConfig config;
    private final int probeGrace;
    private final long leadMillis;

    private transient VisitSchedule schedule;
    private transient volatile long lastCompleted;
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
        schedule = new VisitSchedule(context, Math.max(MIN_SCHEDULE_CAPACITY, config.tps() * SCHEDULE_SECONDS));
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        schedule.snapshot(context.getCheckpointId());
    }

    @Override
    public void open(OpenContext openContext) {
        traffic = new SyntheticTraffic(config);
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
        if (probeGrace >= 0 && preparingProbe(planned, out)) {
            return;
        }
        var plan = traffic.plan(salt.value(), index);
        var visit = toRecord(plan, planned);
        var deliveries = plan.duplicate() ? List.of(visit, visit.copy()) : List.of(visit);
        visits.inc();
        if (plan.duplicate()) {
            duplicates.inc();
        }
        if (plan.late()) {
            long releaseAt = visit.timestampSeconds * 1000L + config.lateDelayMinutes() * OutputLayout.MINUTE_MS;
            delay(deliveries, releaseAt, timers);
        } else {
            emitAll(deliveries, out, timers.currentProcessingTime());
        }
    }

    private static OutgoingRecord toRecord(SyntheticTraffic.Planned visit, long eventMillis) {
        long seconds = Math.floorDiv(eventMillis, 1000L);
        return OutgoingRecord.visit(visit.eventId().toString(), visit.userId(), seconds, visit.value(seconds));
    }

    private void delay(List<OutgoingRecord> deliveries, long releaseAt, TimerService timers) throws Exception {
        var batch = pending.get(releaseAt);
        if (batch == null) {
            batch = new ArrayList<>();
            timers.registerProcessingTimeTimer(releaseAt);
        }
        batch.addAll(deliveries);
        pending.put(releaseAt, batch);
        addPending(deliveries.size());
        delaysScheduled.inc();
    }

    /** Hold ordinary traffic until four timely visits, one retry and one late visit have been sent. */
    private boolean preparingProbe(long now, Collector<OutgoingRecord> out) throws Exception {
        long grace = probeGrace * 1000L;
        Long deadline = probeDeadline.value();
        if (deadline == null) {
            long start = OutputLayout.minuteStart(now - grace);
            long cutoff = start + OutputLayout.MINUTE_MS + grace;
            if (cutoff - now < PROBE_MARGIN_MS) {
                return true; // Too close to the cutoff. Wait for the next minute.
            }
            for (int i = 1; i <= 4; i++) {
                var visit = toRecord(traffic.probeVisit(start, i), start);
                emit(visit, out, now);
                if (i == 1) {
                    emit(visit.copy(), out, now);
                }
            }
            probeStart.update(start);
            probeDeadline.update(cutoff);
            probeMinuteSeconds = start / 1000L;
            return true;
        }

        // Restore the original minute even if the configured grace period changed.
        if (probeMinuteSeconds == 0) {
            probeMinuteSeconds = probeStart.value() / 1000L;
        }
        if (deadline < 0) {
            return false; // A negative checkpointed deadline marks a completed probe.
        }
        long start = probeMinuteSeconds * 1000L;
        long cutoff = start + OutputLayout.MINUTE_MS + grace;
        if (now < cutoff + LATE_PROBE_MS) {
            return true;
        }
        emit(toRecord(traffic.probeVisit(start, 5), start), out, now);
        probeDeadline.update(-cutoff);
        return false;
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<OutgoingRecord> out) throws Exception {
        long now = ctx.timerService().currentProcessingTime();
        // A late checkpoint can miss a timer. Heartbeats also drain newly committed visits.
        for (var ready = schedule.poll(now); ready != null; ready = schedule.poll(now)) {
            shape(ready.f0, ready.f1, ctx.timerService(), out);
        }
        List<OutgoingRecord> due = pending.get(timestamp);
        if (due != null) {
            pending.remove(timestamp);
            addPending(-due.size());
            emitAll(due, out, now);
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

    private void emitAll(List<OutgoingRecord> records, Collector<OutgoingRecord> out, long now) {
        for (var record : records) {
            emit(record, out, now);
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
