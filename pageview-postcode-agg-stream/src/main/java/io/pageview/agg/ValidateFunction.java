package io.pageview.agg;

import io.pageview.common.Pageview;
import io.pageview.common.PageviewParser;
import io.pageview.common.flink.KafkaEnvelope;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

/**
 * Parses the four-field contract and rejects malformed values and implausibly future-dated visits.
 * The future guard compares the payload time with broker intake time. Logs carry offsets and reason codes only.
 */
public class ValidateFunction extends ProcessFunction<KafkaEnvelope, VisitEvent> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(ValidateFunction.class);

    private final long futureSkewMillis;

    private transient Counter invalidJson;
    private transient Counter invalidFields;
    private transient Counter futureTimestamp;
    private transient Counter invalidTotal;

    public ValidateFunction(Duration futureSkew) {
        this.futureSkewMillis = futureSkew.toMillis();
    }

    @Override
    public void open(OpenContext openContext) {
        var g = getRuntimeContext().getMetricGroup();
        invalidJson = g.counter("invalid_json");
        invalidFields = g.counter("invalid_fields");
        futureTimestamp = g.counter("invalid_future_timestamp");
        invalidTotal = g.counter("invalid_records");
    }

    @Override
    public void processElement(KafkaEnvelope e, Context ctx, Collector<VisitEvent> out) {
        PageviewParser.Result r = PageviewParser.parse(e.value);
        if (!r.valid()) {
            (r.rejection() == PageviewParser.Rejection.MALFORMED_JSON ? invalidJson : invalidFields).inc();
            invalidTotal.inc();
            LOG.info("rejected offset={} reason={}", e.offset, r.rejection().metricSuffix);
            return;
        }
        Pageview p = r.pageview();
        if (p.timestampMillis() > e.brokerTimestamp + futureSkewMillis) {
            futureTimestamp.inc();
            invalidTotal.inc();
            LOG.info("rejected offset={} reason=future_timestamp skew_ms={}", e.offset,
                    p.timestampMillis() - e.brokerTimestamp);
            return;
        }
        out.collect(new VisitEvent(p.postcode(), p.timestampMillis(), e.brokerTimestamp, e.offset));
    }
}
