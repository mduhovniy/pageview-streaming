package io.pageview.common.flink;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;

/**
 * Shared duplicate rule, keyed by {@link PageviewEnvelope#identity()}.
 *
 * <p>The first delivery of an identity passes. Repeats within {@code horizon} of the first arrival are
 * dropped and counted. Cleanup uses an event-time timer on arrival time, so state cannot expire during an outage
 * while duplicates are still waiting in the backlog. A resend after the horizon passes again; it normally misses
 * its original live window anyway. Legitimate identical payloads with different ids are never collapsed.
 */
public class DeduplicateFunction extends KeyedProcessFunction<String, PageviewEnvelope, PageviewEnvelope>
        implements CheckpointListener {
    private transient volatile long lastCompleted;

    @Override
    public void notifyCheckpointComplete(long checkpointId) {
        lastCompleted = Math.max(lastCompleted, checkpointId);
    }

    private final long horizonMillis;

    private transient ValueState<Long> firstSeen;
    private transient Counter duplicates;
    private transient Counter contractViolations;
    private transient Counter unique;

    public DeduplicateFunction(Duration horizon) {
        this.horizonMillis = horizon.toMillis();
    }

    @Override
    public void open(OpenContext openContext) {
        firstSeen = getRuntimeContext().getState(new ValueStateDescriptor<>("first-seen", Types.LONG));
        duplicates = getRuntimeContext().getMetricGroup().counter("duplicates");
        getRuntimeContext().getMetricGroup().addGroup("KinesisAnalytics")
                .gauge("LastCompletedCheckpoint", (Gauge<Long>) () -> lastCompleted);
        getRuntimeContext().getMetricGroup().addGroup("KinesisAnalytics").gauge("VisitDuplicates", (Gauge<Long>) duplicates::getCount);
        contractViolations = getRuntimeContext().getMetricGroup().counter("event_id_contract_violations");
        unique = getRuntimeContext().getMetricGroup().counter("unique_deliveries");
    }

    @Override
    public void processElement(PageviewEnvelope e, Context ctx, Collector<PageviewEnvelope> out) throws Exception {
        if (!e.eventIdValid) {
            contractViolations.inc();
        }
        Long first = firstSeen.value();
        if (first != null) {
            long expiry = first + horizonMillis;
            // The next watermark may still be behind this record, particularly during replay.
            if (e.arrivalMillis < expiry) {
                duplicates.inc();
                return;
            }
            ctx.timerService().deleteEventTimeTimer(expiry);
        }
        firstSeen.update(e.arrivalMillis);
        ctx.timerService().registerEventTimeTimer(e.arrivalMillis + horizonMillis);
        unique.inc();
        out.collect(e);
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<PageviewEnvelope> out) {
        firstSeen.clear();
    }
}
