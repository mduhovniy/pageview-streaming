package io.pageview.common.flink;

import io.pageview.common.Pageview;

import java.util.UUID;

/** One delivery, including the original bytes and the source partition or shard label. */
public record PageviewEnvelope(String partition, String eventId, long brokerMillis, byte[] value,
                               String postcode, Long timestamp) {
    public static PageviewEnvelope of(String partition, String key, long brokerMillis, byte[] value) {
        byte[] bytes = value == null ? new byte[0] : value;
        Pageview visit = Pageview.parse(bytes);
        return new PageviewEnvelope(partition, eventId(key), brokerMillis, bytes,
                visit == null ? null : visit.postcode(), visit == null ? null : visit.timestamp());
    }

    private static String eventId(String key) {
        if (key == null || key.length() != 36) {
            return null;
        }
        try {
            return UUID.fromString(key).toString().equals(key) ? key : null;
        } catch (IllegalArgumentException invalidId) {
            return null;
        }
    }

    public boolean valid() {
        return eventId != null && postcode != null;
    }

    public long eventMillis() {
        return timestamp * 1000L;
    }

    public boolean countable(long futureSkewMillis) {
        return valid() && eventMillis() <= brokerMillis + futureSkewMillis;
    }

    /** Flink keys cannot be null. Records without an ID bypass deduplication. */
    public String dedupKey() {
        return eventId == null ? partition : eventId;
    }

    @Override
    public String toString() {
        return "PageviewEnvelope{" + partition + ", broker=" + brokerMillis + ", valid=" + valid() + "}";
    }
}
