package io.pageview.agg;

/** A validated, de-duplicated visit reduced to what the count needs. Flink POJO. */
public class VisitEvent {

    public String postcode;
    /** Payload event time, epoch milliseconds. */
    public long eventMillis;
    /** Transport arrival time, epoch milliseconds. */
    public long arrivalMillis;
    /** Source position, for logs only. */
    public String position;

    public VisitEvent() {
    }

    public VisitEvent(String postcode, long eventMillis, long arrivalMillis, String position) {
        this.postcode = postcode;
        this.eventMillis = eventMillis;
        this.arrivalMillis = arrivalMillis;
        this.position = position;
    }

    @Override
    public String toString() {
        return "VisitEvent{position=" + position + ", eventMillis=" + eventMillis + ", arrivalMillis=" + arrivalMillis + "}";
    }
}
