package io.pageview.generator.stream;

import io.pageview.common.Settings;
import io.pageview.common.flink.JobSetup;
import io.pageview.common.stream.StreamConfig;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.connector.datagen.source.GeneratorFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Live traffic: a rate-limited {@code DataGeneratorSource} with an effectively unbounded count, a stamp, the delay
 * step keyed by event ID and the selected sink, all at the cluster's parallelism. TPS is shared by all subtasks.
 *
 * <p>Settings: STREAM_BACKEND and its transport settings (see {@link StreamConfig}), TPS (1), LATE_PERCENT (0.1),
 * LATE_DELAY_MINUTES (2), DUPLICATE_PERCENT (0.1), SEED (1), CHECKPOINT_INTERVAL_SECONDS (10).
 */
public final class GeneratorJob {

    public static final String JOB_NAME = "pageview-generator-stream";
    static final int CHECKPOINT_SECONDS = 10;
    private static final Logger LOG = LoggerFactory.getLogger(GeneratorJob.class);

    private GeneratorJob() {
    }

    public static void main(String[] args) throws Exception {
        Settings settings = Settings.fromEnvironment();
        StreamConfig stream = StreamConfig.from(settings);
        TrafficConfig traffic = TrafficConfig.from(settings);
        LOG.info("generator backend={} tps={} late_percent={} late_delay_minutes={} duplicate_percent={}",
                settings.require("STREAM_BACKEND"), traffic.tps(), traffic.latePercent(), traffic.lateDelayMinutes(),
                traffic.duplicatePercent());
        StreamExecutionEnvironment env = JobSetup.environment(settings, CHECKPOINT_SECONDS);
        build(env, traffic, PageviewSink.build(stream));
        env.execute(settings.get("job.name", JOB_NAME));
    }

    static void build(StreamExecutionEnvironment env, TrafficConfig traffic, Sink<Visit> sink) {
        DataGeneratorSource<Long> source = new DataGeneratorSource<>(
                (GeneratorFunction<Long, Long>) index -> index,
                Long.MAX_VALUE,
                RateLimiterStrategy.perSecond(traffic.tps()),
                Types.LONG);
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "rate-limited-visits")
                .uid("visit-sequence").name("Rate-limited visit sequence")
                .map(new SyntheticTraffic(traffic)).returns(TypeInformation.of(Visit.class))
                .uid("visit-stamp").name("Stamp visits")
                .keyBy(Visit::eventId)
                .process(new DelayVisits(traffic.lateDelayMinutes())).uid("visit-delays").name("Delays and duplicates")
                .sinkTo(sink).uid("pageview-sink").name("Pageview sink");
    }
}
