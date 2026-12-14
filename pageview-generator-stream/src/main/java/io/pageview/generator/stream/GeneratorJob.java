package io.pageview.generator.stream;

import io.pageview.common.Settings;
import io.pageview.common.flink.JobSetup;
import io.pageview.common.stream.StreamConfig;
import io.pageview.common.traffic.TrafficConfig;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.connector.datagen.source.GeneratorFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Live traffic as a single-slot Flink job: a rate-limited {@code DataGeneratorSource} with an effectively unbounded
 * count, a stateful shaper for delays, duplicates and progress, and the selected sink. The job never finishes on
 * its own; the operator or the controller stops it.
 *
 * <p>Settings: STREAM_BACKEND and its transport settings (see {@link StreamConfig}), TPS (1), LATE_PERCENT (0.1),
 * LATE_DELAY_MINUTES (2), DUPLICATE_PERCENT (0.1), SEED (1), CHECKPOINT_INTERVAL_SECONDS (10).
 * Set PROBE_GRACE_SECONDS to the aggregation grace period to check the first minute before live traffic.
 */
public final class GeneratorJob {

    public static final String JOB_NAME = "pageview-generator-stream";
    private static final Logger LOG = LoggerFactory.getLogger(GeneratorJob.class);

    private GeneratorJob() {
    }

    public static void main(String[] args) throws Exception {
        Settings s = Settings.fromEnvironment(args);
        // Validate everything before touching the cluster.
        StreamConfig stream = StreamConfig.from(s, StreamConfig.Role.SINK, null);
        TrafficConfig traffic = TrafficConfig.from(s);
        LOG.info("generator {} tps={} late_percent={} late_delay_minutes={} duplicate_percent={}", stream.describe(),
                traffic.tps(), traffic.latePercent(), traffic.lateDelayMinutes(), traffic.duplicatePercent());
        StreamExecutionEnvironment env = JobSetup.environment(s);
        int probeGrace = s.getInt("probe.grace.seconds", -1);
        build(env, traffic, PageviewSink.build(stream), probeGrace);
        env.execute(s.get("job.name", JOB_NAME));
    }

    public static DataStream<OutgoingRecord> build(StreamExecutionEnvironment env, TrafficConfig traffic,
                                                   Sink<OutgoingRecord> sink) {
        return build(env, traffic, sink, -1);
    }

    private static DataStream<OutgoingRecord> build(StreamExecutionEnvironment env, TrafficConfig traffic,
                                                    Sink<OutgoingRecord> sink, int probeGrace) {
        var checkpoints = env.getCheckpointConfig();
        long lead = checkpoints.isCheckpointingEnabled() ? 2 * checkpoints.getCheckpointInterval() : 0L;
        DataGeneratorSource<Long> source = new DataGeneratorSource<>(
                (GeneratorFunction<Long, Long>) index -> index,
                Long.MAX_VALUE,
                RateLimiterStrategy.perSecond(traffic.tps()),
                Types.LONG);
        DataStream<OutgoingRecord> records = env
                .fromSource(source, WatermarkStrategy.noWatermarks(), "rate-limited-visits")
                .uid("visit-sequence").name("Rate-limited visit sequence").setParallelism(1)
                .keyBy(i -> 0)
                .process(new VisitShaper(traffic, probeGrace, lead))
                .uid("visit-shaper").name("Delays, duplicates and progress").setParallelism(1);
        records.sinkTo(sink).uid("pageview-sink").name("Pageview sink").setParallelism(1);
        return records;
    }
}
