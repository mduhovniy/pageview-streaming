package io.pageview.common.flink;

import io.pageview.common.Settings;
import io.pageview.common.stream.StreamConfig;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.aws.config.AWSConfigConstants;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kinesis.source.KinesisStreamsSource;
import org.apache.flink.connector.kinesis.source.config.KinesisSourceConfigOptions;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;

import java.time.Duration;
import java.util.Objects;
import java.util.Properties;

/** Each reader owns its own stream position and duplicate history. */
public final class PageviewSource {

    private PageviewSource() {
    }

    /** The transport-specific operator IDs prevent restoring Kafka offsets into a Kinesis reader or vice versa. */
    public static DataStream<PageviewEnvelope> read(StreamExecutionEnvironment env, Settings settings, String group) {
        StreamConfig stream = StreamConfig.from(settings);
        if (stream instanceof StreamConfig.Kafka kafka) {
            return env.fromSource(kafkaSource(kafka, group), arrivalTimeWatermarks(), "kafka-pageviews")
                    .uid("kafka-source").name("kafka pageviews (arrival time)").setParallelism(1);
        }
        if (stream instanceof StreamConfig.Kinesis kinesis) {
            return env.fromSource(kinesisSource(kinesis), arrivalTimeWatermarks(), "kinesis-pageviews",
                            TypeInformation.of(PageviewEnvelope.class))
                    .uid("kinesis-source").name("kinesis pageviews (arrival time)").setParallelism(1);
        }
        throw new IllegalStateException("Unsupported stream configuration");
    }

    /** Heartbeats advance the arrival watermark before they are filtered out. */
    public static DataStream<PageviewEnvelope> uniqueVisits(DataStream<PageviewEnvelope> deliveries, Settings settings) {
        Duration horizon = settings.getSeconds("dedup.horizon.seconds", 3600);
        if (horizon.isZero() || horizon.isNegative()) {
            throw new IllegalArgumentException("DEDUP_HORIZON_SECONDS must be positive");
        }
        return deliveries
                .filter(new ProgressFilter()).uid("drop-progress").name("Drop progress records")
                .keyBy(PageviewEnvelope::identity)
                .process(new DeduplicateFunction(horizon)).uid("dedup").name("Deduplicate by event_id");
    }

    /** One partition or shard. The watermark is the largest broker timestamp seen minus one millisecond. */
    public static WatermarkStrategy<PageviewEnvelope> arrivalTimeWatermarks() {
        return WatermarkStrategy.<PageviewEnvelope>forMonotonousTimestamps()
                .withTimestampAssigner((event, ignored) -> event.arrivalMillis());
    }

    private static KafkaSource<PageviewEnvelope> kafkaSource(StreamConfig.Kafka kafka, String group) {
        Properties properties = new Properties();
        properties.putAll(kafka.properties());
        return KafkaSource.<PageviewEnvelope>builder()
                .setBootstrapServers(kafka.bootstrapServers())
                .setTopics(kafka.topic())
                .setGroupId(Objects.requireNonNullElse(kafka.groupOverride(), group))
                // Restored jobs use their checkpoints. Fresh jobs resume the group or read from the beginning.
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
                .setDeserializer(new KafkaEnvelopeDeserializer())
                .setProperties(properties)
                .build();
    }

    private static KinesisStreamsSource<PageviewEnvelope> kinesisSource(StreamConfig.Kinesis kinesis) {
        var config = new Configuration();
        config.set(KinesisSourceConfigOptions.STREAM_INITIAL_POSITION, KinesisSourceConfigOptions.InitialPosition.TRIM_HORIZON);
        config.set(KinesisSourceConfigOptions.READER_TYPE, KinesisSourceConfigOptions.ReaderType.POLLING);
        // KinesisReadPacing also limits busy reads and SDK retries on the shared shard.
        config.set(KinesisSourceConfigOptions.READER_EMPTY_RECORDS_FETCH_INTERVAL, kinesis.emptyReadInterval());
        config.set(KinesisSourceConfigOptions.SHARD_GET_RECORDS_MAX, kinesis.getRecordsMax());
        config.setString(AWSConfigConstants.AWS_REGION, kinesis.region());
        if (kinesis.endpoint() != null) {
            config.setString(AWSConfigConstants.AWS_ENDPOINT, kinesis.endpoint());
        }
        return KinesisStreamsSource.<PageviewEnvelope>builder()
                .setStreamArn(kinesis.streamArn())
                .setSourceConfig(config)
                .setDeserializationSchema(new KinesisEnvelopeDeserializer())
                .setPreserveShardOrder(true)
                .setRetryStrategyMinDelay(Duration.ofMillis(300))
                .setRetryStrategyMaxDelay(Duration.ofSeconds(5))
                .setRetryStrategyMaxAttempts(20)
                .build();
    }
}
