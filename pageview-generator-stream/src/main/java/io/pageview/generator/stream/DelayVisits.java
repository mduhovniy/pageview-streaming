package io.pageview.generator.stream;

import io.pageview.common.OutputLayout;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Keyed by event ID. On-time visits pass straight through. A late visit keeps its original bytes in keyed state
 * until a one-shot processing-time timer fires {@code LATE_DELAY_MINUTES} later. A duplicate is sent right after
 * its original, delayed or not.
 */
final class DelayVisits extends KeyedProcessFunction<String, Visit, Visit> {

    private final long delayMillis;

    private transient ValueState<Visit> held;
    private transient Counter scheduled;
    private transient Counter released;
    private transient Counter duplicates;
    private transient Counter deliveries;

    DelayVisits(int delayMinutes) {
        this.delayMillis = delayMinutes * OutputLayout.MINUTE_MS;
    }

    @Override
    public void open(OpenContext openContext) {
        held = getRuntimeContext().getState(new ValueStateDescriptor<>("held-visit", TypeInformation.of(Visit.class)));
        var g = getRuntimeContext().getMetricGroup();
        scheduled = g.counter("generator_delays_scheduled");
        released = g.counter("generator_delayed_released");
        duplicates = g.counter("generator_duplicates_injected");
        deliveries = g.counter("generator_business_records");
        // This subtask's view since its last start. Restored timers can release more than were scheduled.
        g.gauge("generator_pending_delayed", (Gauge<Long>) () -> Math.max(0, scheduled.getCount() - released.getCount()));
    }

    @Override
    public void processElement(Visit visit, Context ctx, Collector<Visit> out) throws Exception {
        if (!visit.late()) {
            send(visit, out);
            return;
        }
        held.update(visit);
        ctx.timerService().registerProcessingTimeTimer(ctx.timerService().currentProcessingTime() + delayMillis);
        scheduled.inc();
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<Visit> out) throws Exception {
        Visit visit = held.value();
        if (visit != null) {
            held.clear();
            released.inc();
            send(visit, out);
        }
    }

    private void send(Visit visit, Collector<Visit> out) {
        out.collect(visit);
        deliveries.inc();
        if (visit.duplicate()) {
            out.collect(visit);
            deliveries.inc();
            duplicates.inc();
        }
    }
}
