package io.pageview.common.flink;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFilterFunction;
import org.apache.flink.metrics.Counter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Validates transport metadata, drops progress records after they have advanced the source watermark, and counts
 * business deliveries (the denominator for duplicate and late-rate alerts).
 */
public class ProgressFilter extends RichFilterFunction<PageviewEnvelope> {

    private static final Logger LOG = LoggerFactory.getLogger(ProgressFilter.class);

    private transient Counter progress;
    private transient Counter business;
    private transient Counter untrustedArrival;
    private transient Counter invalidMetadata;
    private transient Counter arrivalRegressions;
    private transient long maxArrival;
    private transient boolean warned;

    @Override
    public void open(OpenContext openContext) {
        var g = getRuntimeContext().getMetricGroup();
        progress = g.counter("progress_records");
        business = g.counter("business_deliveries");
        // The metric name predates the Kinesis adapter: an arrival clock the transport cannot vouch for.
        untrustedArrival = g.counter("non_log_append_time_records");
        invalidMetadata = g.counter("transport_metadata_invalid");
        arrivalRegressions = g.counter("arrival_clock_regressions");
        maxArrival = Long.MIN_VALUE;
    }

    @Override
    public boolean filter(PageviewEnvelope event) {
        if (!event.arrivalTrusted()) {
            untrustedArrival.inc();
            if (!warned) {
                warned = true;
                LOG.warn("record {} has no trusted arrival time; check the topic's message.timestamp.type", event.position());
            }
        }
        if (event.arrivalMillis() < maxArrival) {
            arrivalRegressions.inc();
        } else {
            maxArrival = event.arrivalMillis();
        }
        if (event.kind() == PageviewEnvelope.Kind.UNKNOWN) {
            invalidMetadata.inc();
        }
        if (event.kind() == PageviewEnvelope.Kind.PROGRESS) {
            progress.inc();
            return false;
        }
        business.inc();
        return true;
    }
}
