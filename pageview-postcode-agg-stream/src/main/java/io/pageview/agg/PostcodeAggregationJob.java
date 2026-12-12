package io.pageview.agg;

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
 * Postcode Aggregation Stream: Kafka (group {@code agg-v1}) → dedup by event id → validate →
 * key by UTC minute → count per postcode → one object per minute at {@code minuteEnd + GRACE_SECONDS}.
 *
 * <p>Settings (argument {@code --grace.seconds 5} or environment {@code GRACE_SECONDS=5}):
 * KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC, KAFKA_GROUP_ID, OUTPUT_URI, S3_ENDPOINT, S3_PATH_STYLE, AWS_REGION,
 * GRACE_SECONDS (5), FUTURE_SKEW_SECONDS (60), DEDUP_HORIZON_SECONDS (3600), CHECKPOINT_INTERVAL_SECONDS (10).
 */
public final class PostcodeAggregationJob {

    public static final String JOB_NAME = "pageview-postcode-agg-stream";

    private PostcodeAggregationJob() {
    }

    public static void main(String[] args) throws Exception {
        Settings s = Settings.fromEnvironment(args);
        StreamExecutionEnvironment env = JobSetup.environment(s);
        DataStream<KafkaEnvelope> business = PageviewSource.businessRecords(env, s, PageviewContract.AGG_GROUP);
        build(business, s, ObjectStoreSpec.fromSettings(s));
        env.execute(s.get("job.name", JOB_NAME));
    }

    /** The processing graph after the source, separated so tests can supply their own source. */
    public static DataStream<String> build(DataStream<KafkaEnvelope> business, Settings s, ObjectStoreSpec output) {
        DataStream<MinuteResult> minutes = business
                .keyBy(KafkaEnvelope::identity)
                .process(new DeduplicateFunction(s.getSeconds("dedup.horizon.seconds", 3600)))
                .uid("dedup").name("Deduplicate by event_id")
                .process(new ValidateFunction(s.getSeconds("future.skew.seconds", 60)))
                .uid("validate").name("Validate pageview")
                .keyBy(MinuteCounter::keyOf)
                .process(new MinuteCounter(s.getSeconds("grace.seconds", 5), s.getSeconds("closed.retention.seconds", 3600)))
                .uid("minute-counter").name("Count per postcode and minute");
        DataStream<String> keys = minutes
                .process(new MinutePublisher(output))
                .uid("minute-publisher").name("Publish minute object");
        keys.sinkTo(new DiscardingSink<>()).uid("published-keys").name("Published keys");
        return keys;
    }
}
