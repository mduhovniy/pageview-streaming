package io.pageview.common.flink;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;

/**
 * Shared duplicate rule, keyed by {@link KafkaEnvelope#identity()}.
 *
 * <p>The first delivery of an identity passes. Repeats within {@code horizon} of the first broker append are
 * dropped and counted. Cleanup uses an event-time timer on broker time, so state cannot expire during an outage
 * while duplicates are still waiting in the backlog. A resend after the horizon passes again; it normally misses
 * its original live window anyway. Legitimate identical payloads with different ids are never collapsed.
 */
public class DeduplicateFunction extends KeyedProcessFunction<String, KafkaEnvelope, KafkaEnvelope> {

    private static final long serialVersionUID = 1L;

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
        contractViolations = getRuntimeContext().getMetricGroup().counter("event_id_contract_violations");
        unique = getRuntimeContext().getMetricGroup().counter("unique_deliveries");
    }

    @Override
    public void processElement(KafkaEnvelope e, Context ctx, Collector<KafkaEnvelope> out) throws Exception {
        if (!e.eventIdValid) {
            contractViolations.inc();
        }
        Long first = firstSeen.value();
        if (first != null) {
            long expiry = first + horizonMillis;
            // The next watermark may still be behind this record, particularly during replay.
            if (e.brokerTimestamp < expiry) {
                duplicates.inc();
                return;
            }
            ctx.timerService().deleteEventTimeTimer(expiry);
        }
        firstSeen.update(e.brokerTimestamp);
        ctx.timerService().registerEventTimeTimer(e.brokerTimestamp + horizonMillis);
        unique.inc();
        out.collect(e);
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<KafkaEnvelope> out) {
        firstSeen.clear();
    }
}
