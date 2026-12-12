package io.pageview.common.flink;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFilterFunction;
import org.apache.flink.metrics.Counter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Drops progress records after they have advanced the source watermark, and counts business deliveries
 * (the denominator for duplicate and late-rate alerts).
 */
public class ProgressFilter extends RichFilterFunction<KafkaEnvelope> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(ProgressFilter.class);

    private transient Counter progress;
    private transient Counter business;
    private transient Counter createTime;
    private transient boolean warned;

    @Override
    public void open(OpenContext openContext) {
        progress = getRuntimeContext().getMetricGroup().counter("progress_records");
        business = getRuntimeContext().getMetricGroup().counter("business_deliveries");
        createTime = getRuntimeContext().getMetricGroup().counter("non_log_append_time_records");
    }

    @Override
    public boolean filter(KafkaEnvelope e) {
        if (!e.logAppendTime) {
            createTime.inc();
            if (!warned) {
                warned = true;
                LOG.warn("record {} is not stamped with LogAppendTime; check the topic's message.timestamp.type",
                        e.deliveryId());
            }
        }
        if (e.progress) {
            progress.inc();
            return false;
        }
        business.inc();
        return true;
    }
}
