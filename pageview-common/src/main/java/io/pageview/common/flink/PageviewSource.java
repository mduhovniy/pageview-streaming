package io.pageview.common.flink;

import io.pageview.common.stream.StreamConfig;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.aws.config.AWSConfigConstants;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.KafkaSourceBuilder;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kinesis.source.KinesisStreamsSource;
import org.apache.flink.connector.kinesis.source.config.KinesisSourceConfigOptions;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.time.Duration;
import java.util.Map;
import java.util.Properties;

/**
 * Builds the selected source for a consumer job.
 *
 * <p>Stream time is <b>arrival time</b> (Kafka LogAppendTime or Kinesis ApproximateArrivalTimestamp), not the
 * payload timestamp. With one partition or shard the source watermark is the largest arrival time seen minus one
 * millisecond, including progress records. A record whose arrival clock went backwards keeps its own arrival time
 * for admission but cannot move the watermark back. Deadlines therefore stay stable across pauses and restores.
 */
public final class PageviewSource {

    private PageviewSource() {
    }

    public static KafkaSource<PageviewEnvelope> kafkaSource(StreamConfig c) {
        KafkaSourceBuilder<PageviewEnvelope> b = KafkaSource.<PageviewEnvelope>builder()
                .setBootstrapServers(c.kafkaBootstrap())
                .setTopics(c.kafkaTopic())
                .setGroupId(c.kafkaGroupId())
                // A fresh job (no checkpoint) starts from its group's committed offsets, else the earliest record.
                // A restored job always uses the offsets in its checkpoint or savepoint.
                .setStartingOffsets(OffsetsInitializer.committedOffsets(
                        org.apache.kafka.clients.consumer.OffsetResetStrategy.EARLIEST))
                .setDeserializer(new KafkaEnvelopeDeserializer());
        Properties props = new Properties();
        // Pass through extra client settings, e.g. KAFKA_PROPERTY_SECURITY_PROTOCOL=SASL_SSL.
        for (Map.Entry<String, String> e : c.kafkaProperties().entrySet()) {
            props.setProperty(e.getKey(), e.getValue());
        }
        b.setProperties(props);
        return b.build();
    }

    /** Polling reader from TRIM_HORIZON with shard order preserved. No enhanced fan-out. */
    public static KinesisStreamsSource<PageviewEnvelope> kinesisSource(StreamConfig c) {
        return KinesisStreamsSource.<PageviewEnvelope>builder()
                .setStreamArn(c.kinesisStreamArn())
                .setSourceConfig(kinesisConfig(c))
                .setDeserializationSchema(new KinesisEnvelopeDeserializer())
                .setPreserveShardOrder(true)
                // Throttled calls back off with jitter inside the SDK retry strategy.
                .setRetryStrategyMinDelay(Duration.ofMillis(300))
                .setRetryStrategyMaxDelay(Duration.ofSeconds(5))
                .setRetryStrategyMaxAttempts(20)
                .build();
    }

    static Configuration kinesisConfig(StreamConfig c) {
        Configuration conf = new Configuration();
        conf.set(KinesisSourceConfigOptions.STREAM_INITIAL_POSITION, KinesisSourceConfigOptions.InitialPosition.TRIM_HORIZON);
        conf.set(KinesisSourceConfigOptions.READER_TYPE, KinesisSourceConfigOptions.ReaderType.POLLING);
        // KinesisReadPacing also limits busy reads and SDK retries on the single shared shard.
        conf.set(KinesisSourceConfigOptions.READER_EMPTY_RECORDS_FETCH_INTERVAL, c.kinesisEmptyReadInterval());
        conf.set(KinesisSourceConfigOptions.SHARD_GET_RECORDS_MAX, c.kinesisGetRecordsMax());
        conf.setString(AWSConfigConstants.AWS_REGION, c.kinesisRegion());
        if (c.kinesisEndpoint() != null) {
            conf.setString(AWSConfigConstants.AWS_ENDPOINT, c.kinesisEndpoint());
        }
        return conf;
    }

    /** Watermarks follow arrival time; progress records advance them and are filtered out downstream. */
    public static WatermarkStrategy<PageviewEnvelope> arrivalTimeWatermarks() {
        return WatermarkStrategy.<PageviewEnvelope>forMonotonousTimestamps()
                .withTimestampAssigner((e, recordTs) -> e.arrivalMillis);
    }

    /** Selected source plus a filter that drops progress records after they have advanced stream time. */
    public static SingleOutputStreamOperator<PageviewEnvelope> businessRecords(
            StreamExecutionEnvironment env, StreamConfig c) {
        DataStreamSource<PageviewEnvelope> source = switch (c.backend()) {
            case KAFKA -> env.fromSource(kafkaSource(c), arrivalTimeWatermarks(), "kafka-pageviews");
            case KINESIS -> env.fromSource(kinesisSource(c), arrivalTimeWatermarks(), "kinesis-pageviews",
                    TypeInformation.of(PageviewEnvelope.class));
        };
        // Different uids: a savepoint from one transport can never restore into the other.
        return source
                .uid(c.backend().label() + "-source")
                .name(c.backend().label() + " pageviews (arrival time)")
                .setParallelism(1)
                .filter(new ProgressFilter())
                .uid("drop-progress")
                .name("Drop progress records");
    }
}
