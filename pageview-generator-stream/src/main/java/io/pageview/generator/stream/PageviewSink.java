package io.pageview.generator.stream;

import io.pageview.common.stream.StreamConfig;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.connector.aws.config.AWSConfigConstants;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kinesis.sink.KinesisStreamsSink;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.nio.charset.StandardCharsets;
import java.util.Properties;

/**
 * The generator's selectable sink. Both deliver at least once; readers deduplicate by event ID.
 * The event ID is the Kafka record key or the Kinesis partition key, so the broker spreads visits over all
 * partitions or shards. The value is the original JSON. Kinesis records are never aggregated (no KPL).
 */
public final class PageviewSink {

    private PageviewSink() {
    }

    public static Sink<Visit> build(StreamConfig stream) {
        if (stream instanceof StreamConfig.Kafka kafka) {
            return kafka(kafka);
        }
        if (stream instanceof StreamConfig.Kinesis kinesis) {
            return kinesis(kinesis);
        }
        throw new IllegalStateException("Unsupported stream configuration");
    }

    private static KafkaSink<Visit> kafka(StreamConfig.Kafka kafka) {
        Properties p = new Properties();
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.LINGER_MS_CONFIG, "0");
        p.put(ProducerConfig.CLIENT_ID_CONFIG, "pageview-generator-stream");
        return KafkaSink.<Visit>builder()
                .setBootstrapServers(kafka.bootstrapServers())
                .setKafkaProducerConfig(p)
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .setRecordSerializer(new KafkaSerializer(kafka.topic()))
                .build();
    }

    /** Batch writes by event ID. Kinesis hashes each key to a shard independently of the writer. */
    private static KinesisStreamsSink<Visit> kinesis(StreamConfig.Kinesis kinesis) {
        Properties properties = new Properties();
        properties.setProperty(AWSConfigConstants.AWS_REGION, kinesis.region());
        return KinesisStreamsSink.<Visit>builder()
                .setStreamArn(kinesis.streamArn())
                .setKinesisClientProperties(properties)
                .setSerializationSchema(Visit::value)
                .setPartitionKeyGenerator(Visit::eventId)
                .setFailOnError(false)
                .setMaxBatchSize(100)
                .setMaxInFlightRequests(1)
                .setMaxBufferedRequests(10_000)
                .setMaxTimeInBufferMS(100)
                .setMaxBatchSizeInBytes(1024 * 1024)
                .setMaxRecordSizeInBytes(64 * 1024)
                .build();
    }

    static final class KafkaSerializer implements KafkaRecordSerializationSchema<Visit> {
        private final String topic;

        KafkaSerializer(String topic) {
            this.topic = topic;
        }

        @Override
        public ProducerRecord<byte[], byte[]> serialize(Visit visit, KafkaSinkContext context, Long timestamp) {
            // No timestamp and no headers: the topic stamps LogAppendTime and the key carries the identity.
            return new ProducerRecord<>(topic, null, null, visit.eventId().getBytes(StandardCharsets.UTF_8), visit.value());
        }
    }
}
