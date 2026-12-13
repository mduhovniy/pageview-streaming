package io.pageview.common;

/**
 * Names shared by the producer and both consumers. Changing any of these is a contract change.
 */
public final class PageviewContract {

    /** Default Kafka topic. One partition, {@code message.timestamp.type=LogAppendTime}. */
    public static final String TOPIC = "pageviews";

    /** Kafka header carrying a UTF-8 UUID, created once per logical visit. */
    public static final String HEADER_EVENT_ID = "event_id";

    /** Kafka header that marks a non-business record. */
    public static final String HEADER_RECORD_TYPE = "record_type";

    /** {@link #HEADER_RECORD_TYPE} value of a time-progress record with an empty value. */
    public static final String RECORD_TYPE_PROGRESS = "progress";

    /** Consumer group of the raw archive job. */
    public static final String RAW_GROUP = "raw-v1";

    /** Consumer group of the postcode aggregation job. */
    public static final String AGG_GROUP = "agg-v1";

    /** Kinesis partition key of a visit: {@code v1:visit:<uuid>}. Kinesis has no headers, so identity lives here. */
    public static final String KINESIS_VISIT_KEY_PREFIX = "v1:visit:";

    /** Kinesis partition key of a progress record. */
    public static final String KINESIS_PROGRESS_KEY = "v1:progress";

    private PageviewContract() {
    }

    /** True when the value is a 36-character UUID. */
    public static boolean isUuid(String s) {
        if (s == null || s.length() != 36) {
            return false;
        }
        try {
            java.util.UUID.fromString(s);
            return true;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }
}
