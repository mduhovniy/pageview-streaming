package io.pageview.common.flink;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;

/**
 * Keyed by {@code event_id}. The first delivery of an ID passes and sets a flag that expires {@code horizon}
 * after it was written. A repeat inside the horizon is dropped without rewriting the flag, so it cannot extend
 * the horizon. Once the flag has expired the ID is accepted again.
 *
 * <p>TTL runs on processing time: a pause or a fast replay can change the outcome near expiry, and the two
 * readers may disagree there. Records without a valid ID cannot be deduplicated; they are counted and passed on
 * so the raw archive can keep them under {@code raw/invalid/}.
 */
public class DeduplicateFunction extends KeyedProcessFunction<String, PageviewEnvelope, PageviewEnvelope> {

    private final Duration horizon;

    private transient ValueState<Boolean> seen;
    private transient Counter deliveries;
    private transient Counter duplicates;
    private transient Counter unique;
    private transient Counter invalidIds;

    public DeduplicateFunction(Duration horizon) {
        if (horizon.isZero() || horizon.isNegative()) {
            throw new IllegalArgumentException("DEDUP_HORIZON_SECONDS must be positive");
        }
        this.horizon = horizon;
    }

    @Override
    public void open(OpenContext openContext) {
        var descriptor = new ValueStateDescriptor<>("seen", Types.BOOLEAN);
        descriptor.enableTimeToLive(StateTtlConfig.newBuilder(horizon)
                .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                .build());
        seen = getRuntimeContext().getState(descriptor);
        var metrics = getRuntimeContext().getMetricGroup();
        // Every delivery: the denominator for duplicate and late-rate alerts.
        deliveries = metrics.counter("business_deliveries");
        duplicates = metrics.counter("duplicates");
        unique = metrics.counter("unique_deliveries");
        invalidIds = metrics.counter("invalid_event_ids");
        metrics.addGroup("KinesisAnalytics").gauge("VisitDuplicates", (Gauge<Long>) duplicates::getCount);
    }

    @Override
    public void processElement(PageviewEnvelope event, Context ctx, Collector<PageviewEnvelope> out) throws Exception {
        deliveries.inc();
        if (event.eventId() == null) {
            invalidIds.inc();
            out.collect(event);
            return;
        }
        if (seen.value() != null) {
            duplicates.inc();
            return;
        }
        seen.update(true);
        unique.inc();
        out.collect(event);
    }
}
