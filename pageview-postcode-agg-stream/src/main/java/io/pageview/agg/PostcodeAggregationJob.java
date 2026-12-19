package io.pageview.agg;

import io.pageview.common.Settings;
import io.pageview.common.flink.DeliveryFilter;
import io.pageview.common.flink.JobSetup;
import io.pageview.common.flink.PageviewEnvelope;
import io.pageview.common.flink.PageviewSource;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.core.fs.Path;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.time.Duration;

/**
 * Final pageview counts per postcode and UTC event minute.
 *
 * <p>The source keeps only countable visits, so a rejected record never moves a watermark or keeps a silent split
 * active. Source watermarks follow the payload time minus grace. Unique visits are counted per (postcode, bucket) in
 * one-minute event-time windows, then a consecutive one-minute {@code windowAll} sums the partial values into one
 * sorted result for a single file writer. A minute closes once every active split has seen event time at least
 * one grace period past its end. There is no broker-time cutoff: late visits are only archived by raw.
 */
public final class PostcodeAggregationJob {

    public static final String JOB_NAME = "pageview-postcode-agg-stream";
    static final int CHECKPOINT_SECONDS = 10;
    static final OutputTag<PostcodeCount> LATE = new OutputTag<>("late-visits", TypeInformation.of(PostcodeCount.class));

    private PostcodeAggregationJob() {
    }

    public static void main(String[] args) throws Exception {
        Settings settings = Settings.fromEnvironment();
        var env = JobSetup.environment(settings, CHECKPOINT_SECONDS);
        var watermarks = watermarks(gracePeriod(settings), idleTimeout(settings));
        var visits = PageviewSource.read(env, settings, "agg-v2",
                countableVisits(settings), watermarks);
        build(visits, settings, new Path(settings.require("output.uri")));
        env.execute(settings.get("job.name", JOB_NAME));
    }

    /**
     * Bounded out-of-orderness on the payload time: each split's watermark is its highest event time minus grace.
     * A split without visits for {@code idleTimeout} is idle and leaves the minimum.
     */
    static WatermarkStrategy<PageviewEnvelope> watermarks(Duration grace, Duration idleTimeout) {
        WatermarkStrategy<PageviewEnvelope> strategy = WatermarkStrategy
                .<PageviewEnvelope>forBoundedOutOfOrderness(grace)
                .withTimestampAssigner((visit, brokerTimestamp) -> visit.eventMillis());
        return idleTimeout.isZero() ? strategy : strategy.withIdleness(idleTimeout);
    }

    /** {@code countable} holds only countable visits and already carries the watermarks from {@link #watermarks}. */
    static void build(DataStream<PageviewEnvelope> countable, Settings settings, Path base) {
        var visits = PageviewSource.uniqueVisits(countable, settings)
                .transform("Countable visits", TypeInformation.of(PostcodeCount.class),
                        new Visits(gracePeriod(settings), idleTimeout(settings)))
                .uid("countable");

        var partials = visits
                .keyBy(v -> Tuple2.of(v.postcode(), v.bucket()), Types.TUPLE(Types.STRING, Types.INT))
                .window(TumblingEventTimeWindows.of(Duration.ofMinutes(1)))
                .sideOutputLateData(LATE)
                .reduce(PostcodeCount::plus)
                .uid("partial-counts").name("Partial counts per postcode bucket");

        partials.getSideOutput(LATE)
                .process(new CountLate()).uid("late-counter").name("Late visit counter")
                .sinkTo(new DiscardingSink<>()).uid("late-sink").name("Late visits (raw keeps them)");

        partials
                .windowAll(TumblingEventTimeWindows.of(Duration.ofMinutes(1)))
                .process(new PublishMinute())
                .uid("minute-totals").name("Merge minute totals")
                .sinkTo(MinuteFiles.sink(base)).uid("minute-files").name("Minute NDJSON parts").setParallelism(1);
    }

    static Duration gracePeriod(Settings settings) {
        int seconds = settings.getInt("grace.seconds", 5);
        if (seconds < 0 || seconds > 3600) {
            throw new IllegalArgumentException("GRACE_SECONDS must be from 0 to 3600");
        }
        return Duration.ofSeconds(seconds);
    }

    private static Duration idleTimeout(Settings settings) {
        return settings.getSeconds("idle.timeout.seconds", 30);
    }

    static DeliveryFilter countableVisits(Settings settings) {
        return DeliveryFilter.countable(settings.getSeconds("future.skew.seconds", 60));
    }

    /**
     * Unique visits to bucketed events, measuring how far closing the oldest open minute is overdue. An operator
     * rather than a function, so watermarks close minutes even when no further visit reaches this subtask.
     */
    static final class Visits extends AbstractStreamOperator<PostcodeCount>
            implements OneInputStreamOperator<PageviewEnvelope, PostcodeCount> {
        private final long graceMillis;
        private final long idleMillis;
        private transient Counter accepted;
        private transient MinuteOverdue overdue;

        Visits(Duration grace, Duration idleTimeout) {
            this.graceMillis = grace.toMillis();
            this.idleMillis = idleTimeout.toMillis();
        }

        @Override
        public void open() throws Exception {
            super.open();
            var metrics = getMetricGroup();
            accepted = metrics.counter("accepted_visits");
            overdue = new MinuteOverdue(graceMillis, idleMillis);
            Gauge<Long> late = () -> overdue.millis(System.currentTimeMillis());
            metrics.gauge("minute_overdue_ms", late);
            metrics.addGroup("KinesisAnalytics").gauge("MinuteOverdueMillis", late);
        }

        @Override
        public void processElement(StreamRecord<PageviewEnvelope> record) {
            PageviewEnvelope visit = record.getValue();
            accepted.inc();
            overdue.visit(visit.eventMillis(), System.currentTimeMillis());
            output.collect(record.replace(PostcodeCount.one(visit)));
        }

        @Override
        public void processWatermark(Watermark mark) throws Exception {
            overdue.watermark(mark.getTimestamp());
            super.processWatermark(mark);
        }

        long overdueMillis(long now) {
            return overdue.millis(now);
        }
    }

    static final class CountLate extends ProcessFunction<PostcodeCount, PostcodeCount> {
        private transient Counter late;

        @Override
        public void open(OpenContext openContext) {
            var metrics = getRuntimeContext().getMetricGroup();
            late = metrics.counter("late_visits");
            metrics.addGroup("KinesisAnalytics").gauge("VisitLate", (Gauge<Long>) late::getCount);
        }

        @Override
        public void processElement(PostcodeCount visit, Context ctx, Collector<PostcodeCount> out) {
            late.inc();
        }
    }
}
