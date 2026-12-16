package io.pageview.common.flink;

import io.pageview.common.PageviewContract;
import io.pageview.common.flink.PageviewEnvelope.Kind;
import io.pageview.common.stream.SourcePosition;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kinesis.source.serialization.KinesisDeserializationSchema;
import org.apache.flink.util.Collector;
import software.amazon.awssdk.services.kinesis.model.Record;

import java.time.Instant;

/**
 * Kinesis adapter. Kinesis has no record headers, so the producer puts the identity in the partition key:
 * {@code v1:visit:<uuid>} for a visit and {@code v1:progress} for a progress record. The full sequence number is
 * kept as a decimal string. {@code ApproximateArrivalTimestamp} is the arrival clock; it is neither exact nor
 * monotonic, so downstream operators keep their own non-decreasing watermark. Records are never aggregated (no KPL).
 */
public class KinesisEnvelopeDeserializer implements KinesisDeserializationSchema<PageviewEnvelope> {

    @Override
    public void deserialize(Record record, String streamArn, String shardId, Collector<PageviewEnvelope> out) {
        out.collect(toEnvelope(record, streamName(streamArn), shardId));
    }

    public static PageviewEnvelope toEnvelope(Record record, String streamName, String shardId) {
        String key = record.partitionKey();
        Kind kind = Kind.UNKNOWN;
        String eventId = null;
        if (PageviewContract.KINESIS_PROGRESS_KEY.equals(key)) {
            kind = Kind.PROGRESS;
        } else if (key != null && key.startsWith(PageviewContract.KINESIS_VISIT_KEY_PREFIX)) {
            kind = Kind.VISIT;
            eventId = key.substring(PageviewContract.KINESIS_VISIT_KEY_PREFIX.length());
        }
        var position = new SourcePosition(SourcePosition.kinesisStream(streamName, shardId), record.sequenceNumber());
        Instant arrival = record.approximateArrivalTimestamp();
        byte[] value = record.data() == null ? new byte[0] : record.data().asByteArray();
        return new PageviewEnvelope(position, arrival == null ? 0L : arrival.toEpochMilli(),
                arrival != null, eventId, kind, value);
    }

    /** {@code arn:aws:kinesis:<region>:<account>:stream/<name>} to {@code <name>}; anything else is kept as is. */
    static String streamName(String arnOrName) {
        int i = arnOrName == null ? -1 : arnOrName.lastIndexOf(":stream/");
        return i < 0 ? String.valueOf(arnOrName) : arnOrName.substring(i + ":stream/".length());
    }

    @Override
    public TypeInformation<PageviewEnvelope> getProducedType() {
        return TypeInformation.of(PageviewEnvelope.class);
    }
}
