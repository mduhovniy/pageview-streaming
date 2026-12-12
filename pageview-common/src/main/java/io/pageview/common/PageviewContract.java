package io.pageview.common;

/**
 * Names shared by the producer and both consumers. Changing any of these is a contract change.
 */
public final class PageviewContract {

    /** Default topic. One partition, {@code message.timestamp.type=LogAppendTime}. */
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

    private PageviewContract() {
    }
}
