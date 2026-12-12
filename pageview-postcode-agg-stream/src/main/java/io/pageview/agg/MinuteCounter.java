package io.pageview.agg;

import io.pageview.common.OutputLayout;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentSkipListSet;

/**
 * Keyed by UTC minute start. Counts accepted visits per postcode and publishes the whole minute once, when
 * broker time reaches {@code minuteEnd + grace}.
 *
 * <p>Admission rule: a visit counts only if Kafka appended it strictly before the cutoff. This is checked on
 * every visit, so it does not depend on when the next periodic watermark arrives. A closed minute is never
 * reopened, even if the broker clock regresses.
 */
public class MinuteCounter extends KeyedProcessFunction<Long, VisitEvent, MinuteResult> {

    private static final long serialVersionUID = 1L;

    private final long graceMillis;
    private final long closedRetentionMillis;

    private transient MapState<String, Long> counts;
    private transient ValueState<Boolean> closed;
    private transient Counter accepted;
    private transient Counter late;
    private transient Counter regressions;
    /** Cutoffs of populated, unpublished minutes seen by this instance; drives the freshness gauge only. */
    private transient ConcurrentSkipListSet<Long> openCutoffs;

    public MinuteCounter(Duration grace, Duration closedRetention) {
        this.graceMillis = grace.toMillis();
        this.closedRetentionMillis = closedRetention.toMillis();
    }

    public static long keyOf(VisitEvent v) {
        return OutputLayout.minuteStart(v.eventMillis);
    }

    @Override
    public void open(OpenContext openContext) {
        counts = getRuntimeContext().getMapState(new MapStateDescriptor<>("postcode-counts", Types.STRING, Types.LONG));
        closed = getRuntimeContext().getState(new ValueStateDescriptor<>("closed", Types.BOOLEAN));
        var g = getRuntimeContext().getMetricGroup();
        accepted = g.counter("accepted_visits");
        late = g.counter("late_visits");
        regressions = g.counter("late_after_close_before_cutoff");
        openCutoffs = new ConcurrentSkipListSet<>();
        // Wall-clock time a populated minute has been waiting past its cutoff; 0 when nothing is pending.
        g.gauge("pending_minute_overdue_ms", (Gauge<Long>) () -> {
            Long oldest = openCutoffs.isEmpty() ? null : openCutoffs.first();
            return oldest == null ? 0L : Math.max(0L, System.currentTimeMillis() - oldest);
        });
        g.gauge("open_minutes", (Gauge<Integer>) () -> openCutoffs.size());
    }

    private long cutoff(long minuteStart) {
        return minuteStart + OutputLayout.MINUTE_MS + graceMillis;
    }

    @Override
    public void processElement(VisitEvent v, Context ctx, Collector<MinuteResult> out) throws Exception {
        long minute = ctx.getCurrentKey();
        long cutoff = cutoff(minute);
        boolean isClosed = Boolean.TRUE.equals(closed.value());
        if (isClosed || v.brokerMillis >= cutoff || ctx.timerService().currentWatermark() >= cutoff) {
            late.inc();
            if (v.brokerMillis < cutoff) {
                // Broker clock went backwards after the minute closed; never reopen it.
                regressions.inc();
            }
            return;
        }
        Long c = counts.get(v.postcode);
        counts.put(v.postcode, c == null ? 1L : c + 1);
        ctx.timerService().registerEventTimeTimer(cutoff);
        openCutoffs.add(cutoff);
        accepted.inc();
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<MinuteResult> out) throws Exception {
        long minute = ctx.getCurrentKey();
        long cutoff = cutoff(minute);
        if (timestamp == cutoff) {
            TreeMap<String, Long> sorted = new TreeMap<>();
            for (Map.Entry<String, Long> e : counts.entries()) {
                sorted.put(e.getKey(), e.getValue());
            }
            if (!sorted.isEmpty()) {
                String[] pcs = sorted.keySet().toArray(new String[0]);
                long[] ns = sorted.values().stream().mapToLong(Long::longValue).toArray();
                out.collect(new MinuteResult(minute, cutoff, pcs, ns));
            }
            counts.clear();
            openCutoffs.remove(cutoff);
            closed.update(true);
            ctx.timerService().registerEventTimeTimer(cutoff + closedRetentionMillis);
        } else if (timestamp == cutoff + closedRetentionMillis) {
            closed.clear();
        }
    }
}
