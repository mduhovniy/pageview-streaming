package io.pageview.raw;

import io.pageview.common.PageviewContract;
import io.pageview.common.Settings;
import io.pageview.common.flink.DeduplicateFunction;
import io.pageview.common.flink.JobSetup;
import io.pageview.common.flink.KafkaEnvelope;
import io.pageview.common.flink.PageviewSource;
import io.pageview.common.store.ObjectStoreSpec;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;

/**
 * Raw Pageview Stream: Kafka (group {@code raw-v1}) → dedup by event id → original bytes into
 * {@code raw/year=YYYY/day=MM-DD/hour-HH.ndjson}, keyed by broker arrival hour, refreshed every 15 s.
 *
 * <p>Settings: KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC, KAFKA_GROUP_ID, OUTPUT_URI, S3_ENDPOINT, S3_PATH_STYLE,
 * AWS_REGION, RAW_REFRESH_SECONDS (15), DEDUP_HORIZON_SECONDS (3600), CHECKPOINT_INTERVAL_SECONDS (10).
 */
public final class RawPageviewJob {

    public static final String JOB_NAME = "pageview-raw-stream";

    private RawPageviewJob() {
    }

    public static void main(String[] args) throws Exception {
        Settings s = Settings.fromEnvironment(args);
        StreamExecutionEnvironment env = JobSetup.environment(s);
        DataStream<KafkaEnvelope> business = PageviewSource.businessRecords(env, s, PageviewContract.RAW_GROUP);
        build(business, s, ObjectStoreSpec.fromSettings(s));
        env.execute(s.get("job.name", JOB_NAME));
    }

    public static DataStream<String> build(DataStream<KafkaEnvelope> business, Settings s, ObjectStoreSpec output) {
        DataStream<String> keys = business
                .keyBy(KafkaEnvelope::identity)
                .process(new DeduplicateFunction(s.getSeconds("dedup.horizon.seconds", 3600)))
                .uid("dedup").name("Deduplicate by event_id")
                .keyBy(e -> 0)
                .process(new RawHourWriter(output, s.getSeconds("raw.refresh.seconds", 15)))
                .uid("raw-hour-writer").name("Raw hour snapshot writer");
        keys.sinkTo(new DiscardingSink<>()).uid("published-keys").name("Published keys");
        return keys;
    }
}
