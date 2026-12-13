package io.pageview.common.flink;

import io.pageview.common.stream.SourcePosition;

import java.util.Arrays;
import java.util.Objects;

/**
 * One delivery as both consumers see it, independent of the transport: the kind (visit or progress), the stable
 * event id, the original value bytes, the transport's arrival time and the source position.
 *
 * <p>{@link #stream} names one ordered sequence, for example {@code kafka:pageviews:0} or
 * {@code kinesis:pageviews-run:shardId-000000000000}. {@link #sequence} is the position inside it as a decimal
 * string: a Kafka offset, or a Kinesis sequence number that can be wider than 64 bits. Compare positions only with
 * {@link SourcePosition}. A Flink POJO (public fields, no-arg constructor) so it serialises without Kryo.
 */
public class PageviewEnvelope {

    public String stream;
    public String sequence;
    /** Transport arrival time in epoch milliseconds: Kafka LogAppendTime or Kinesis ApproximateArrivalTimestamp. */
    public long arrivalMillis;
    /** False when the transport could not prove the arrival clock, for example a Kafka CreateTime topic. */
    public boolean arrivalTrusted;
    /** The producer's event id, or null when absent. */
    public String eventId;
    /** True when {@link #eventId} parses as a UUID. */
    public boolean eventIdValid;
    public boolean progress;
    /** True when the transport metadata did not follow the contract (unknown record type or partition key). */
    public boolean metadataInvalid;
    public byte[] value;

    public PageviewEnvelope() {
    }

    public PageviewEnvelope(String stream, String sequence, long arrivalMillis, boolean arrivalTrusted,
                            String eventId, boolean eventIdValid, boolean progress, byte[] value) {
        this.stream = stream;
        this.sequence = sequence;
        this.arrivalMillis = arrivalMillis;
        this.arrivalTrusted = arrivalTrusted;
        this.eventId = eventId;
        this.eventIdValid = eventIdValid;
        this.progress = progress;
        this.value = value;
    }

    public SourcePosition position() {
        return new SourcePosition(stream, sequence);
    }

    /** The transport delivery identity, used when the producer broke the event-id contract. */
    public String deliveryId() {
        return "delivery:" + stream + "/" + sequence;
    }

    /** Deduplication identity: the producer's event id when valid, otherwise the delivery identity. */
    public String identity() {
        return eventIdValid ? eventId : deliveryId();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof PageviewEnvelope e)) {
            return false;
        }
        return arrivalMillis == e.arrivalMillis && arrivalTrusted == e.arrivalTrusted
                && eventIdValid == e.eventIdValid && progress == e.progress && metadataInvalid == e.metadataInvalid
                && Objects.equals(stream, e.stream) && Objects.equals(sequence, e.sequence)
                && Objects.equals(eventId, e.eventId) && Arrays.equals(value, e.value);
    }

    @Override
    public int hashCode() {
        return Objects.hash(stream, sequence);
    }

    /** Never includes the value or event id: logs carry positions and reason codes only. */
    @Override
    public String toString() {
        return "PageviewEnvelope{" + stream + "@" + sequence + ", arrival=" + arrivalMillis + ", progress=" + progress + "}";
    }
}
