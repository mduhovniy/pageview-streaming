package io.pageview.agg;

/** A validated, de-duplicated visit reduced to what the count needs. Flink POJO. */
public class VisitEvent {

    public String postcode;
    /** Payload event time, epoch milliseconds. */
    public long eventMillis;
    /** Broker append time, epoch milliseconds. */
    public long brokerMillis;
    public long offset;

    public VisitEvent() {
    }

    public VisitEvent(String postcode, long eventMillis, long brokerMillis, long offset) {
        this.postcode = postcode;
        this.eventMillis = eventMillis;
        this.brokerMillis = brokerMillis;
        this.offset = offset;
    }

    @Override
    public String toString() {
        return "VisitEvent{offset=" + offset + ", eventMillis=" + eventMillis + ", brokerMillis=" + brokerMillis + "}";
    }
}
