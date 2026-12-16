package io.pageview.agg;

import io.pageview.common.Pageview;
import io.pageview.common.PageviewParser;
import io.pageview.common.flink.PageviewEnvelope;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

/**
 * Parses the four-field contract and rejects malformed values and implausibly future-dated visits.
 * The future guard compares the payload time with the arrival time. Logs carry positions and reason codes only.
 */
public class ValidateFunction extends ProcessFunction<PageviewEnvelope, VisitEvent> {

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
        g.addGroup("KinesisAnalytics").gauge("VisitInvalid", (Gauge<Long>) invalidTotal::getCount);
    }

    @Override
    public void processElement(PageviewEnvelope event, Context ctx, Collector<VisitEvent> out) {
        PageviewParser.Result parsed = PageviewParser.parse(event.value());
        if (!parsed.valid()) {
            (parsed.rejection() == PageviewParser.Rejection.MALFORMED_JSON ? invalidJson : invalidFields).inc();
            invalidTotal.inc();
            LOG.info("rejected position={} reason={}", event.position(), parsed.rejection().metricSuffix);
            return;
        }
        Pageview visit = parsed.pageview();
        if (visit.timestampMillis() > event.arrivalMillis() + futureSkewMillis) {
            futureTimestamp.inc();
            invalidTotal.inc();
            LOG.info("rejected position={} reason=future_timestamp skew_ms={}", event.position(),
                    visit.timestampMillis() - event.arrivalMillis());
            return;
        }
        out.collect(new VisitEvent(visit.postcode(), visit.timestampMillis(), event.arrivalMillis()));
    }
}
