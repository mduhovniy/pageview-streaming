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

/**
 * Each reader owns its own stream positions and duplicate history. The raw job reads every delivery without
 * watermarks; the aggregation job keeps only countable visits and attaches event-time watermarks here, at the
 * source and before any shuffle.
 */
public final class PageviewSource {

    private PageviewSource() {
    }

    /** The transport-specific operator IDs prevent restoring Kafka offsets into a Kinesis reader or vice versa. */
    public static DataStream<PageviewEnvelope> read(StreamExecutionEnvironment env, Settings settings, String group,
                                                    DeliveryFilter filter,
                                                    WatermarkStrategy<PageviewEnvelope> watermarks) {
        StreamConfig stream = StreamConfig.from(settings);
        if (stream instanceof StreamConfig.Kafka kafka) {
            return env.fromSource(kafkaSource(kafka, group, filter), watermarks, "kafka-pageviews")
                    .uid("kafka-source").name("Kafka pageviews");
        }
        if (stream instanceof StreamConfig.Kinesis kinesis) {
            return env.fromSource(kinesisSource(kinesis, filter), watermarks, "kinesis-pageviews",
                            TypeInformation.of(PageviewEnvelope.class))
                    .uid("kinesis-source").name("Kinesis pageviews");
        }
        throw new IllegalStateException("Unsupported stream configuration");
    }

    /**
     * {@code keyBy(event_id)} and drop repeats inside the horizon. Broker routing and Flink key groups are
     * independent, so this shuffle is needed even though retries share a partition.
     */
    public static DataStream<PageviewEnvelope> uniqueVisits(DataStream<PageviewEnvelope> deliveries, Settings settings) {
        Duration horizon = settings.getSeconds("dedup.horizon.seconds", 600);
        return deliveries
                .keyBy(PageviewEnvelope::dedupKey)
                .process(new DeduplicateFunction(horizon)).uid("dedup").name("Deduplicate by event_id");
    }

    private static KafkaSource<PageviewEnvelope> kafkaSource(StreamConfig.Kafka kafka, String group, DeliveryFilter filter) {
        return KafkaSource.<PageviewEnvelope>builder()
                .setBootstrapServers(kafka.bootstrapServers())
                .setTopics(kafka.topic())
                .setGroupId(group)
                // Restored jobs use their checkpoints. Fresh jobs resume the group or read from the beginning.
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
                .setDeserializer(new KafkaEnvelopeDeserializer(filter))
                .build();
    }

    private static KinesisStreamsSource<PageviewEnvelope> kinesisSource(StreamConfig.Kinesis kinesis, DeliveryFilter filter) {
        var config = new Configuration();
        config.set(KinesisSourceConfigOptions.STREAM_INITIAL_POSITION, KinesisSourceConfigOptions.InitialPosition.TRIM_HORIZON);
        config.set(KinesisSourceConfigOptions.READER_TYPE, KinesisSourceConfigOptions.ReaderType.POLLING);
        // KinesisReadPacing also limits busy reads and SDK retries per shard reader.
        config.set(KinesisSourceConfigOptions.READER_EMPTY_RECORDS_FETCH_INTERVAL, Duration.ofSeconds(1));
        config.set(KinesisSourceConfigOptions.SHARD_GET_RECORDS_MAX, 10_000);
        config.setString(AWSConfigConstants.AWS_REGION, kinesis.region());
        return KinesisStreamsSource.<PageviewEnvelope>builder()
                .setStreamArn(kinesis.streamArn())
                .setSourceConfig(config)
                .setDeserializationSchema(new KinesisEnvelopeDeserializer(filter))
                .setPreserveShardOrder(true)
                .setRetryStrategyMinDelay(Duration.ofMillis(300))
                .setRetryStrategyMaxDelay(Duration.ofSeconds(5))
                .setRetryStrategyMaxAttempts(20)
                .build();
    }
}
