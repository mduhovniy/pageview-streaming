package io.pageview.common.flink;

import io.pageview.common.PageviewContract;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.kinesis.model.Record;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * One contract, two adapters: a transport record becomes the same envelope fields whether it arrived from a Kafka
 * partition (headers, offset, LogAppendTime) or a Kinesis shard (partition key, wide sequence, arrival timestamp).
 */
class TransportAdapterContractTest {

    enum Adapter {
        KAFKA {
            @Override
            PageviewEnvelope visit(String id, byte[] value, long seq, long arrival) {
                RecordHeaders h = new RecordHeaders();
                if (id != null) {
                    h.add(PageviewContract.HEADER_EVENT_ID, id.getBytes(StandardCharsets.UTF_8));
                }
                return KafkaEnvelopeDeserializer.toEnvelope(record(h, value, seq, arrival));
            }

            @Override
            PageviewEnvelope progress(long seq, long arrival) {
                RecordHeaders h = new RecordHeaders();
                h.add(PageviewContract.HEADER_RECORD_TYPE, PageviewContract.RECORD_TYPE_PROGRESS.getBytes(StandardCharsets.UTF_8));
                return KafkaEnvelopeDeserializer.toEnvelope(record(h, null, seq, arrival));
            }

            @Override
            PageviewEnvelope unknownKind(long seq, long arrival) {
                RecordHeaders h = new RecordHeaders();
                h.add(PageviewContract.HEADER_RECORD_TYPE, "audit".getBytes(StandardCharsets.UTF_8));
                return KafkaEnvelopeDeserializer.toEnvelope(record(h, "{}".getBytes(StandardCharsets.UTF_8), seq, arrival));
            }

            @Override
            String sequence(long n) {
                return Long.toString(n);
            }

            private ConsumerRecord<byte[], byte[]> record(RecordHeaders h, byte[] value, long offset, long arrival) {
                return new ConsumerRecord<>("pageviews", 0, offset, arrival, TimestampType.LOG_APPEND_TIME,
                        -1, value == null ? -1 : value.length, "k".getBytes(StandardCharsets.UTF_8), value, h, Optional.empty());
            }
        },
        KINESIS {
            @Override
            PageviewEnvelope visit(String id, byte[] value, long seq, long arrival) {
                return toEnvelope(id == null ? "user-1234" : PageviewContract.KINESIS_VISIT_KEY_PREFIX + id, value, seq, arrival);
            }

            @Override
            PageviewEnvelope progress(long seq, long arrival) {
                return toEnvelope(PageviewContract.KINESIS_PROGRESS_KEY, new byte[0], seq, arrival);
            }

            @Override
            PageviewEnvelope unknownKind(long seq, long arrival) {
                return toEnvelope("v2:audit", "{}".getBytes(StandardCharsets.UTF_8), seq, arrival);
            }

            @Override
            String sequence(long n) {
                return Envelopes.Transport.KINESIS.sequence(n);
            }

            private PageviewEnvelope toEnvelope(String key, byte[] value, long seq, long arrival) {
                Record r = Record.builder().partitionKey(key).sequenceNumber(sequence(seq))
                        .approximateArrivalTimestamp(Instant.ofEpochMilli(arrival))
                        .data(SdkBytes.fromByteArray(value)).build();
                return KinesisEnvelopeDeserializer.toEnvelope(r,
                        KinesisEnvelopeDeserializer.streamName("arn:aws:kinesis:eu-west-1:123456789012:stream/pv"),
                        "shardId-000000000000");
            }
        };

        abstract PageviewEnvelope visit(String id, byte[] value, long seq, long arrival);

        abstract PageviewEnvelope progress(long seq, long arrival);

        abstract PageviewEnvelope unknownKind(long seq, long arrival);

        abstract String sequence(long n);
    }

    @ParameterizedTest
    @EnumSource(Adapter.class)
    void visitKeepsBytesIdArrivalAndPosition(Adapter a) {
        String id = UUID.randomUUID().toString();
        byte[] value = "{\"user_id\":1,\"postcode\":\"SW19\",\"webpage\":\"x\",\"timestamp\":1}".getBytes(StandardCharsets.UTF_8);
        PageviewEnvelope e = a.visit(id, value, 2, 1_765_533_882_123L);
        assertThat(e.value).isEqualTo(value);
        assertThat(e.eventId).isEqualTo(id);
        assertThat(e.eventIdValid).isTrue();
        assertThat(e.identity()).isEqualTo(id);
        assertThat(e.progress).isFalse();
        assertThat(e.metadataInvalid).isFalse();
        assertThat(e.arrivalMillis).isEqualTo(1_765_533_882_123L);
        assertThat(e.arrivalTrusted).isTrue();
        assertThat(e.sequence).isEqualTo(a.sequence(2));
        assertThat(e.toString()).doesNotContain(id).doesNotContain("SW19");
    }

    @ParameterizedTest
    @EnumSource(Adapter.class)
    void progressIsDecodedBeforeAnyBusinessRule(Adapter a) {
        PageviewEnvelope e = a.progress(3, 1_000);
        assertThat(e.progress).isTrue();
        assertThat(e.value).isEmpty();
        assertThat(e.eventId).isNull();
        assertThat(e.metadataInvalid).isFalse();
    }

    @ParameterizedTest
    @EnumSource(Adapter.class)
    void missingOrBrokenIdFallsBackToTheDeliveryIdentity(Adapter a) {
        PageviewEnvelope missing = a.visit(null, "{}".getBytes(StandardCharsets.UTF_8), 4, 1_000);
        PageviewEnvelope replay = a.visit(null, "{}".getBytes(StandardCharsets.UTF_8), 4, 2_000);
        PageviewEnvelope broken = a.visit("not-a-uuid", "{}".getBytes(StandardCharsets.UTF_8), 5, 1_000);
        assertThat(missing.eventIdValid).isFalse();
        assertThat(missing.identity()).isEqualTo(replay.identity()).isNotEqualTo(broken.identity());
        assertThat(broken.eventIdValid).isFalse();
    }

    @ParameterizedTest
    @EnumSource(Adapter.class)
    void unknownRecordKindIsFlagged(Adapter a) {
        PageviewEnvelope e = a.unknownKind(6, 1_000);
        assertThat(e.progress).isFalse();
        assertThat(e.metadataInvalid).isTrue();
    }

    @ParameterizedTest
    @EnumSource(Adapter.class)
    void positionsOrderNumericallyWithinTheStream(Adapter a) {
        PageviewEnvelope first = a.visit(UUID.randomUUID().toString(), new byte[0], 2, 1_000);
        PageviewEnvelope later = a.visit(UUID.randomUUID().toString(), new byte[0], 3, 900); // clock went back
        assertThat(later.position().isAfter(first.position())).isTrue();
        assertThat(first.position().stream()).isEqualTo(later.position().stream());
    }
}
