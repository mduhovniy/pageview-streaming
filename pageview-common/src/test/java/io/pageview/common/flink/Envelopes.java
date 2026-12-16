package io.pageview.common.flink;

import io.pageview.common.PageviewContract;
import io.pageview.common.stream.SourcePosition;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.kinesis.model.Record;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

/**
 * Build broker records and run them through the same decoders as the two Flink readers.
 *
 * <p>{@link Transport} lets one contract suite run against both adapters. Kinesis positions start just below a
 * power of ten and exceed 64 bits, so a lexical or {@code long} comparison would fail the same tests.
 */
public final class Envelopes {

    private Envelopes() {
    }

    public enum Transport {
        KAFKA(SourcePosition.kafkaStream("pageviews", 0)),
        KINESIS(SourcePosition.kinesisStream("pageviews-test", "shardId-000000000000"));

        /** 10^56 - 3: the third position already has one more digit. */
        static final BigInteger KINESIS_BASE = BigInteger.TEN.pow(56).subtract(BigInteger.valueOf(3));

        public final String stream;

        Transport(String stream) {
            this.stream = stream;
        }

        /** The n-th position of this transport, increasing with n. */
        public String sequence(long n) {
            return this == KAFKA ? Long.toString(n) : KINESIS_BASE.add(BigInteger.valueOf(n)).toString();
        }

        public PageviewEnvelope visit(long n, String eventId, String value, long arrivalMillis) {
            byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
            if (this == KAFKA) {
                return kafka(n, arrivalMillis, PageviewContract.HEADER_EVENT_ID, eventId, bytes);
            }
            String key = eventId == null ? "user-1234" : PageviewContract.KINESIS_VISIT_KEY_PREFIX + eventId;
            return kinesis(n, arrivalMillis, key, bytes);
        }

        public PageviewEnvelope visit(long n, String postcode, String eventIso, String arrivalIso) {
            long ev = t(eventIso) / 1000L;
            return visit(n, UUID.randomUUID().toString(), json(1000 + n, postcode, ev), t(arrivalIso));
        }

        public PageviewEnvelope progress(long n, long arrivalMillis) {
            return this == KAFKA
                    ? kafka(n, arrivalMillis, PageviewContract.HEADER_RECORD_TYPE, "progress", null)
                    : kinesis(n, arrivalMillis, PageviewContract.KINESIS_PROGRESS_KEY, new byte[0]);
        }

        PageviewEnvelope unknownKind(long n, long arrivalMillis) {
            byte[] bytes = "{}".getBytes(StandardCharsets.UTF_8);
            return this == KAFKA
                    ? kafka(n, arrivalMillis, PageviewContract.HEADER_RECORD_TYPE, "audit", bytes)
                    : kinesis(n, arrivalMillis, "v2:audit", bytes);
        }

        private PageviewEnvelope kafka(long offset, long arrival, String header, String value, byte[] bytes) {
            var headers = new RecordHeaders();
            if (value != null) {
                headers.add(header, value.getBytes(StandardCharsets.UTF_8));
            }
            return KafkaEnvelopeDeserializer.toEnvelope(new ConsumerRecord<>("pageviews", 0, offset, arrival,
                    TimestampType.LOG_APPEND_TIME, -1, bytes == null ? -1 : bytes.length, null, bytes, headers, Optional.empty()));
        }

        private PageviewEnvelope kinesis(long n, long arrival, String key, byte[] bytes) {
            var record = Record.builder().partitionKey(key).sequenceNumber(sequence(n))
                    .approximateArrivalTimestamp(Instant.ofEpochMilli(arrival))
                    .data(SdkBytes.fromByteArray(bytes)).build();
            String name = KinesisEnvelopeDeserializer.streamName("arn:aws:kinesis:eu-west-1:123456789012:stream/pageviews-test");
            return KinesisEnvelopeDeserializer.toEnvelope(record, name, "shardId-000000000000");
        }
    }

    public static long t(String iso) {
        return Instant.parse(iso).toEpochMilli();
    }

    public static String json(long userId, String postcode, long eventSeconds) {
        return "{\"user_id\":" + userId + ",\"postcode\":\"" + postcode
                + "\",\"webpage\":\"www.website.com/index.html\",\"timestamp\":" + eventSeconds + "}";
    }

    public static PageviewEnvelope visit(long offset, String eventId, String value, long arrivalMillis) {
        return Transport.KAFKA.visit(offset, eventId, value, arrivalMillis);
    }

    public static PageviewEnvelope visit(long offset, String postcode, String eventIso, String arrivalIso) {
        return Transport.KAFKA.visit(offset, postcode, eventIso, arrivalIso);
    }
}
