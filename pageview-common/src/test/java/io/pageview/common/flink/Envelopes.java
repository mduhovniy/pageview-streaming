package io.pageview.common.flink;

import io.pageview.common.stream.SourcePosition;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;

/**
 * Test helpers for building envelopes. Shared with the job modules through the test-jar.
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
            return new PageviewEnvelope(stream, sequence(n), arrivalMillis, true, eventId,
                    eventId != null && eventId.length() == 36, false, value.getBytes(StandardCharsets.UTF_8));
        }

        public PageviewEnvelope visit(long n, String postcode, String eventIso, String arrivalIso) {
            long ev = t(eventIso) / 1000L;
            return visit(n, UUID.randomUUID().toString(), json(1000 + n, postcode, ev), t(arrivalIso));
        }

        public PageviewEnvelope progress(long n, long arrivalMillis) {
            return new PageviewEnvelope(stream, sequence(n), arrivalMillis, true, null, false, true, new byte[0]);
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

    public static PageviewEnvelope progress(long offset, long arrivalMillis) {
        return Transport.KAFKA.progress(offset, arrivalMillis);
    }
}
