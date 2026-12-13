package io.pageview.raw;

import io.pageview.common.PageviewContract;
import io.pageview.common.Settings;
import io.pageview.common.flink.DeduplicateFunction;
import io.pageview.common.flink.JobSetup;
import io.pageview.common.flink.PageviewEnvelope;
import io.pageview.common.flink.PageviewSource;
import io.pageview.common.store.ObjectStoreSpec;
import io.pageview.common.stream.StreamConfig;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;

/**
 * Raw Pageview Stream: Kafka (group {@code raw-v1}) or Kinesis → dedup by event id → original bytes into
 * {@code raw/year=YYYY/day=MM-DD/hour-HH.ndjson}, keyed by arrival hour, refreshed every 15 s.
 *
 * <p>Settings: STREAM_BACKEND and its transport settings (see {@link StreamConfig}), OUTPUT_URI, S3_ENDPOINT,
 * S3_PATH_STYLE, AWS_REGION, RAW_REFRESH_SECONDS (15), DEDUP_HORIZON_SECONDS (3600), CHECKPOINT_INTERVAL_SECONDS (10).
 */
public final class RawPageviewJob {

    public static final String JOB_NAME = "pageview-raw-stream";

    private RawPageviewJob() {
    }

    public static void main(String[] args) throws Exception {
        Settings s = Settings.fromEnvironment(args);
        // Validate everything before touching the cluster: a mixed or incomplete configuration never starts.
        StreamConfig stream = StreamConfig.from(s, StreamConfig.Role.SOURCE, PageviewContract.RAW_GROUP);
        ObjectStoreSpec output = ObjectStoreSpec.fromSettings(s);
        validate(s);
        StreamExecutionEnvironment env = JobSetup.environment(s);
        DataStream<PageviewEnvelope> business = PageviewSource.businessRecords(env, stream);
        build(business, s, output);
        env.execute(s.get("job.name", JOB_NAME));
    }

    static void validate(Settings s) {
        if (s.getSeconds("raw.refresh.seconds", 15).toMillis() < 1000) {
            throw new IllegalArgumentException("RAW_REFRESH_SECONDS must be at least 1");
        }
        if (s.getSeconds("dedup.horizon.seconds", 3600).toMillis() <= 0) {
            throw new IllegalArgumentException("DEDUP_HORIZON_SECONDS must be positive");
        }
    }

    public static DataStream<String> build(DataStream<PageviewEnvelope> business, Settings s, ObjectStoreSpec output) {
        DataStream<String> keys = business
                .keyBy(PageviewEnvelope::identity)
                .process(new DeduplicateFunction(s.getSeconds("dedup.horizon.seconds", 3600)))
                .uid("dedup").name("Deduplicate by event_id")
                .keyBy(e -> 0)
                .process(new RawHourWriter(output, s.getSeconds("raw.refresh.seconds", 15)))
                .uid("raw-hour-writer").name("Raw hour snapshot writer");
        keys.sinkTo(new DiscardingSink<>()).uid("published-keys").name("Published keys");
        return keys;
    }
}
