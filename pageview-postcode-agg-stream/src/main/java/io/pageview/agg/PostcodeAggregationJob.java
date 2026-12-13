package io.pageview.agg;

import io.pageview.common.OutputLayout;
import io.pageview.common.PageviewContract;
import io.pageview.common.Settings;
import io.pageview.common.flink.DeduplicateFunction;
import io.pageview.common.flink.JobSetup;
import io.pageview.common.flink.PageviewEnvelope;
import io.pageview.common.flink.PageviewSource;
import io.pageview.common.store.ObjectStoreSpec;
import io.pageview.common.stream.StreamConfig;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;

import java.time.Duration;

/**
 * Postcode Aggregation Stream: Kafka (group {@code agg-v1}) or Kinesis → dedup by event id → validate →
 * check arrival deadline → tumbling visit-time window → one sorted object per populated UTC minute.
 *
 * <p>Settings (argument {@code --grace.seconds 5}, environment {@code GRACE_SECONDS=5} or runtime property):
 * STREAM_BACKEND and its transport settings (see {@link StreamConfig}), OUTPUT_URI, S3_ENDPOINT, S3_PATH_STYLE,
 * AWS_REGION, GRACE_SECONDS (5, whole non-negative seconds), FUTURE_SKEW_SECONDS (60), DEDUP_HORIZON_SECONDS (3600),
 * CHECKPOINT_INTERVAL_SECONDS (10).
 */
public final class PostcodeAggregationJob {

    public static final String JOB_NAME = "pageview-postcode-agg-stream";

    private PostcodeAggregationJob() {
    }

    public static void main(String[] args) throws Exception {
        Settings s = Settings.fromEnvironment(args);
        // Validate everything before touching the cluster: a mixed or incomplete configuration never starts.
        StreamConfig stream = StreamConfig.from(s, StreamConfig.Role.SOURCE, PageviewContract.AGG_GROUP);
        ObjectStoreSpec output = ObjectStoreSpec.fromSettings(s);
        graceSeconds(s);
        StreamExecutionEnvironment env = JobSetup.environment(s);
        DataStream<PageviewEnvelope> business = PageviewSource.businessRecords(env, stream);
        build(business, s, output);
        env.execute(s.get("job.name", JOB_NAME));
    }

    /** GRACE_SECONDS: a whole, non-negative number of seconds, at most one hour. */
    public static Duration graceSeconds(Settings s) {
        String raw = s.get("grace.seconds", "5");
        if (!raw.matches("\\d{1,4}") || Integer.parseInt(raw) > 3600) {
            throw new IllegalArgumentException("GRACE_SECONDS must be a whole number of seconds from 0 to 3600, got " + raw);
        }
        return Duration.ofSeconds(Integer.parseInt(raw));
    }

    /** The processing graph after the source, separated so tests can supply their own source. */
    public static DataStream<String> build(DataStream<PageviewEnvelope> business, Settings s, ObjectStoreSpec output) {
        Duration grace = graceSeconds(s);
        DataStream<MinuteResult> minutes = business
                .keyBy(PageviewEnvelope::identity)
                .process(new DeduplicateFunction(s.getSeconds("dedup.horizon.seconds", 3600)))
                .uid("dedup").name("Deduplicate by event_id")
                .process(new ValidateFunction(s.getSeconds("future.skew.seconds", 60)))
                .uid("validate").name("Validate pageview")
                .transform("Admit visits by arrival time", TypeInformation.of(VisitEvent.class), new MinuteAdmission(grace))
                .uid("minute-admission")
                .keyBy(visit -> OutputLayout.minuteStart(visit.eventMillis))
                .window(TumblingEventTimeWindows.of(Duration.ofMinutes(1)))
                .aggregate(new CountPostcodes(), new CountPostcodes.ToMinute(grace.toMillis()),
                        Types.MAP(Types.STRING, Types.LONG), TypeInformation.of(MinuteResult.class))
                .uid("postcode-minute").name("Count postcodes per minute");
        DataStream<String> keys = minutes
                .process(new MinutePublisher(output))
                .uid("minute-publisher").name("Publish minute object");
        keys.sinkTo(new DiscardingSink<>()).uid("published-keys").name("Published keys");
        return keys;
    }
}
