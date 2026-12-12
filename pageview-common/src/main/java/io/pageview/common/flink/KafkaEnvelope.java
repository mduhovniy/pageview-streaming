package io.pageview.common.flink;

import java.util.Arrays;
import java.util.Objects;

/**
 * The full Kafka record as both jobs see it: original value bytes, headers of interest and broker metadata.
 * A Flink POJO (public fields, no-arg constructor) so it serialises without Kryo.
 */
public class KafkaEnvelope {

    public String topic;
    public int partition;
    public long offset;
    /** Broker append time in epoch milliseconds when the topic uses LogAppendTime. */
    public long brokerTimestamp;
    public boolean logAppendTime;
    /** Value of the {@code event_id} header, or null when absent. */
    public String eventId;
    /** True when {@link #eventId} parses as a UUID. */
    public boolean eventIdValid;
    public boolean progress;
    public byte[] value;

    public KafkaEnvelope() {
    }

    public KafkaEnvelope(String topic, int partition, long offset, long brokerTimestamp, boolean logAppendTime,
                         String eventId, boolean eventIdValid, boolean progress, byte[] value) {
        this.topic = topic;
        this.partition = partition;
        this.offset = offset;
        this.brokerTimestamp = brokerTimestamp;
        this.logAppendTime = logAppendTime;
        this.eventId = eventId;
        this.eventIdValid = eventIdValid;
        this.progress = progress;
        this.value = value;
    }

    /** The Kafka delivery identity, used when the producer broke the event-id contract. */
    public String deliveryId() {
        return "kafka:" + topic + "/" + partition + "/" + offset;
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
        if (!(o instanceof KafkaEnvelope e)) {
            return false;
        }
        return partition == e.partition && offset == e.offset && brokerTimestamp == e.brokerTimestamp
                && logAppendTime == e.logAppendTime && eventIdValid == e.eventIdValid && progress == e.progress
                && Objects.equals(topic, e.topic) && Objects.equals(eventId, e.eventId) && Arrays.equals(value, e.value);
    }

    @Override
    public int hashCode() {
        return Objects.hash(topic, partition, offset);
    }

    /** Never includes the value or event id: logs carry offsets and reason codes only. */
    @Override
    public String toString() {
        return "KafkaEnvelope{" + deliveryId() + ", brokerTs=" + brokerTimestamp + ", progress=" + progress + "}";
    }
}
