package io.pageview.common.flink;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;

/** Test helpers for building envelopes. Shared with the job modules through the test-jar. */
public final class Envelopes {

    private Envelopes() {
    }

    public static long t(String iso) {
        return Instant.parse(iso).toEpochMilli();
    }

    public static String json(long userId, String postcode, long eventSeconds) {
        return "{\"user_id\":" + userId + ",\"postcode\":\"" + postcode
                + "\",\"webpage\":\"www.website.com/index.html\",\"timestamp\":" + eventSeconds + "}";
    }

    public static KafkaEnvelope visit(long offset, String eventId, String value, long brokerMillis) {
        return new KafkaEnvelope("pageviews", 0, offset, brokerMillis, true, eventId,
                eventId != null && eventId.length() == 36, false, value.getBytes(StandardCharsets.UTF_8));
    }

    public static KafkaEnvelope visit(long offset, String postcode, String eventIso, String brokerIso) {
        long ev = t(eventIso) / 1000L;
        return visit(offset, UUID.randomUUID().toString(), json(1000 + offset, postcode, ev), t(brokerIso));
    }

    public static KafkaEnvelope progress(long offset, long brokerMillis) {
        return new KafkaEnvelope("pageviews", 0, offset, brokerMillis, true, null, false, true, new byte[0]);
    }
}
