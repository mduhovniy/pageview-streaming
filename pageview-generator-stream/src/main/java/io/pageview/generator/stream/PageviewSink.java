package io.pageview.generator.stream;

import io.pageview.common.PageviewContract;
import io.pageview.common.stream.StreamConfig;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.connector.aws.config.AWSConfigConstants;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kinesis.sink.KinesisStreamsSink;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;

import java.nio.charset.StandardCharsets;
import java.util.Properties;

/**
 * The generator's selectable sink. Both deliver at least once; consumers deduplicate by event id.
 *
 * <ul>
 *   <li>Kafka: key {@code user_id}, header {@code event_id}, progress with header {@code record_type=progress} and
 *       an empty value. The topic stamps LogAppendTime.</li>
 *   <li>Kinesis: partition key {@code v1:visit:<uuid>} or {@code v1:progress}, original bytes as data, no KPL
 *       aggregation. Records leave within about 100 ms so the arrival clock stays close to the visit time.</li>
 * </ul>
 */
public final class PageviewSink {

    private PageviewSink() {
    }

    public static Sink<OutgoingRecord> build(StreamConfig c) {
        return switch (c.backend()) {
            case KAFKA -> kafka(c);
            case KINESIS -> kinesis(c);
        };
    }

    static KafkaSink<OutgoingRecord> kafka(StreamConfig c) {
        Properties p = new Properties();
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.LINGER_MS_CONFIG, "0");
        p.put(ProducerConfig.CLIENT_ID_CONFIG, "pageview-generator-stream");
        p.putAll(c.kafkaProperties());
        return KafkaSink.<OutgoingRecord>builder()
                .setBootstrapServers(c.kafkaBootstrap())
                .setKafkaProducerConfig(p)
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .setRecordSerializer(new KafkaSerializer(c.kafkaTopic()))
                .build();
    }

    static KinesisStreamsSink<OutgoingRecord> kinesis(StreamConfig c) {
        return KinesisStreamsSink.<OutgoingRecord>builder()
                .setStreamArn(c.kinesisStreamArn())
                .setKinesisClientProperties(kinesisClientProperties(c))
                .setSerializationSchema(r -> r.value)
                .setPartitionKeyGenerator(OutgoingRecord::kinesisPartitionKey)
                .setFailOnError(false)
                .setMaxBatchSize(100)
                .setMaxInFlightRequests(1)
                .setMaxBufferedRequests(10_000)
                .setMaxTimeInBufferMS(100)
                .setMaxBatchSizeInBytes(1024 * 1024)
                .setMaxRecordSizeInBytes(64 * 1024)
                .build();
    }

    static Properties kinesisClientProperties(StreamConfig c) {
        Properties p = new Properties();
        p.setProperty(AWSConfigConstants.AWS_REGION, c.kinesisRegion());
        if (c.kinesisEndpoint() != null) {
            // The local emulator speaks plain HTTP/1.1.
            p.setProperty(AWSConfigConstants.AWS_ENDPOINT, c.kinesisEndpoint());
            p.setProperty(AWSConfigConstants.HTTP_PROTOCOL_VERSION, "HTTP1_1");
        }
        return p;
    }

    static final class KafkaSerializer implements KafkaRecordSerializationSchema<OutgoingRecord> {
        private static final byte[] PROGRESS = PageviewContract.RECORD_TYPE_PROGRESS.getBytes(StandardCharsets.UTF_8);

        private final String topic;

        KafkaSerializer(String topic) {
            this.topic = topic;
        }

        @Override
        public ProducerRecord<byte[], byte[]> serialize(OutgoingRecord r, KafkaSinkContext context, Long timestamp) {
            RecordHeaders headers = new RecordHeaders();
            if (r.progress) {
                headers.add(PageviewContract.HEADER_RECORD_TYPE, PROGRESS);
            } else {
                headers.add(PageviewContract.HEADER_EVENT_ID, r.eventId.getBytes(StandardCharsets.UTF_8));
            }
            // No timestamp: the topic's LogAppendTime is the arrival clock.
            return new ProducerRecord<>(topic, null, null, r.kafkaKey(), r.value, headers);
        }
    }
}
