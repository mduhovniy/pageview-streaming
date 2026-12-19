package io.pageview.common.flink;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.kinesis.model.Record;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

/** Builds broker records and runs them through the same decoders as the two Flink readers. */
public final class Envelopes {

    private Envelopes() {
    }

    public enum Transport {
        KAFKA, KINESIS;

        /** Label of source partition {@code n}, as it appears in raw paths. */
        public String partition(int n) {
            return this == KAFKA ? "kafka-" + n : String.format("shardId-%012d", n);
        }

        public PageviewEnvelope delivery(int partition, String eventId, String value, long brokerMillis) {
            byte[] bytes = value == null ? null : value.getBytes(StandardCharsets.UTF_8);
            if (this == KAFKA) {
                byte[] key = eventId == null ? null : eventId.getBytes(StandardCharsets.UTF_8);
                return KafkaEnvelopeDeserializer.toEnvelope(new ConsumerRecord<>("pageviews", partition, 0L,
                        brokerMillis, TimestampType.LOG_APPEND_TIME, -1, -1, key, bytes, new RecordHeaders(),
                        Optional.empty()));
            }
            var record = Record.builder().partitionKey(eventId).sequenceNumber("1")
                    .approximateArrivalTimestamp(Instant.ofEpochMilli(brokerMillis))
                    .data(bytes == null ? null : SdkBytes.fromByteArray(bytes)).build();
            return KinesisEnvelopeDeserializer.toEnvelope(record, partition(partition));
        }

        /** A valid visit with a fresh ID, delivered on partition 0. */
        public PageviewEnvelope visit(String postcode, String eventIso, String brokerIso) {
            return delivery(0, UUID.randomUUID().toString(), json(1000, postcode, t(eventIso) / 1000), t(brokerIso));
        }
    }

    public static long t(String iso) {
        return Instant.parse(iso).toEpochMilli();
    }

    public static String json(long userId, String postcode, long eventSeconds) {
        return "{\"user_id\":" + userId + ",\"postcode\":\"" + postcode
                + "\",\"webpage\":\"www.website.com/index.html\",\"timestamp\":" + eventSeconds + "}";
    }

    public static PageviewEnvelope delivery(int partition, String eventId, String value, long brokerMillis) {
        return Transport.KAFKA.delivery(partition, eventId, value, brokerMillis);
    }

    public static PageviewEnvelope visit(String postcode, String eventIso, String brokerIso) {
        return Transport.KAFKA.visit(postcode, eventIso, brokerIso);
    }
}
