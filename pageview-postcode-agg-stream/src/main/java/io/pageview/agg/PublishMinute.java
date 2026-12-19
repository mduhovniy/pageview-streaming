package io.pageview.agg;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.streaming.api.functions.windowing.ProcessAllWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.util.HashMap;

/**
 * Emits each closed minute once. Final windows fire in order, so the last emitted window start is enough to
 * recognise a repeat: after a restore, a visit for an already closed minute can reach a fresh window before the
 * first new watermark and would otherwise produce a second, partial result. Such results are suppressed and
 * counted. The check runs once per result and never touches timestamps or watermarks.
 */
final class PublishMinute extends ProcessAllWindowFunction<PostcodeCount, MinuteResult, TimeWindow> {

    private static final ValueStateDescriptor<Long> LAST_EMITTED = new ValueStateDescriptor<>("last-emitted-minute", Types.LONG);

    private transient Counter published;
    private transient Counter suppressed;
    private transient Counter rows;
    private transient PostcodeCounters byPostcode;
    private transient volatile long lastMinute;
    private transient volatile long lastRows;

    @Override
    public void open(OpenContext openContext) {
        MetricGroup metrics = getRuntimeContext().getMetricGroup();
        published = metrics.counter("minutes_published");
        suppressed = metrics.counter("minute_results_suppressed");
        rows = metrics.counter("rows_published");
        metrics.gauge("last_published_minute_seconds", (Gauge<Long>) () -> lastMinute / 1000L);
        metrics.gauge("last_minute_rows", (Gauge<Long>) () -> lastRows);
        byPostcode = new PostcodeCounters(metrics);
    }

    @Override
    public void process(Context context, Iterable<PostcodeCount> partials, Collector<MinuteResult> out) throws Exception {
        var last = context.globalState().getState(LAST_EMITTED);
        long start = context.window().getStart();
        if (last.value() != null && start <= last.value()) {
            suppressed.inc();
            return;
        }
        last.update(start);
        // Only one partial per populated (postcode, bucket) reaches this single writer.
        var totals = new HashMap<String, Long>();
        for (var partial : partials) {
            totals.merge(partial.postcode(), partial.count(), Long::sum);
        }
        var minute = new MinuteResult(start, totals);
        out.collect(minute);
        lastMinute = start;
        lastRows = minute.counts().size();
        published.inc();
        rows.inc(minute.counts().size());
        minute.counts().forEach((postcode, count) -> byPostcode.counter(postcode).inc(count));
    }
}
