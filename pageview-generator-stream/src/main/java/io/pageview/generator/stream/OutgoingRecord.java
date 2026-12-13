package io.pageview.generator.stream;

import io.pageview.common.PageviewContract;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Objects;

/**
 * One record for the selected sink. A visit carries its event id, user id (the Kafka key) and exact value bytes.
 * A progress record has an empty value. Flink POJO.
 */
public class OutgoingRecord {

    public boolean progress;
    public String eventId;
    public long userId;
    /** Visit timestamp in epoch seconds, kept for delay scheduling and logs. */
    public long timestampSeconds;
    public byte[] value;

    public OutgoingRecord() {
    }

    public static OutgoingRecord visit(String eventId, long userId, long timestampSeconds, byte[] value) {
        OutgoingRecord r = new OutgoingRecord();
        r.eventId = eventId;
        r.userId = userId;
        r.timestampSeconds = timestampSeconds;
        r.value = value;
        return r;
    }

    public static OutgoingRecord progressRecord() {
        OutgoingRecord r = new OutgoingRecord();
        r.progress = true;
        r.value = new byte[0];
        return r;
    }

    /** A byte-for-byte resend with the same id. */
    public OutgoingRecord copy() {
        OutgoingRecord r = visit(eventId, userId, timestampSeconds, value.clone());
        r.progress = progress;
        return r;
    }

    /** Kinesis partition key: identity travels in the key because Kinesis has no headers. */
    public String kinesisPartitionKey() {
        return progress ? PageviewContract.KINESIS_PROGRESS_KEY : PageviewContract.KINESIS_VISIT_KEY_PREFIX + eventId;
    }

    public byte[] kafkaKey() {
        return progress ? null : Long.toString(userId).getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof OutgoingRecord r && progress == r.progress && userId == r.userId
                && timestampSeconds == r.timestampSeconds && Objects.equals(eventId, r.eventId)
                && Arrays.equals(value, r.value);
    }

    @Override
    public int hashCode() {
        return Objects.hash(progress, eventId);
    }

    @Override
    public String toString() {
        return progress ? "OutgoingRecord{progress}" : "OutgoingRecord{visit ts=" + timestampSeconds + "}";
    }
}
