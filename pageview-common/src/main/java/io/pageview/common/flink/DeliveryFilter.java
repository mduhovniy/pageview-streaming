package io.pageview.common.flink;

import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.MetricGroup;

import java.io.Serializable;
import java.time.Duration;

/**
 * Which deliveries leave the source. Raw keeps every delivery. Aggregation keeps only countable visits: a rejected
 * record is counted and dropped inside the source, so it never reaches the watermark generator and never keeps an
 * otherwise silent split active.
 */
public final class DeliveryFilter implements Serializable {

    private final boolean countableOnly;
    private final long futureSkewMillis;
    private transient Counter invalid;
    private transient Counter future;

    private DeliveryFilter(boolean countableOnly, long futureSkewMillis) {
        this.countableOnly = countableOnly;
        this.futureSkewMillis = futureSkewMillis;
    }

    public static DeliveryFilter all() {
        return new DeliveryFilter(false, 0);
    }

    /**
     * Valid ID and payload, and no more than {@code futureSkew} ahead of the broker. A negative skew is rejected
     * when the job is built, so it can never turn into pass-through.
     */
    public static DeliveryFilter countable(Duration futureSkew) {
        if (futureSkew.isNegative()) {
            throw new IllegalArgumentException("FUTURE_SKEW_SECONDS must not be negative: " + futureSkew.toSeconds());
        }
        return new DeliveryFilter(true, futureSkew.toMillis());
    }

    void open(MetricGroup metrics) {
        if (!countableOnly) {
            return;
        }
        // The source registers these one level down, under "deserializer".
        invalid = metrics.counter("invalid_records");
        future = metrics.counter("invalid_future_timestamp");
        metrics.addGroup("KinesisAnalytics").gauge("VisitInvalid", (Gauge<Long>) invalid::getCount);
    }

    boolean admit(PageviewEnvelope delivery) {
        if (!countableOnly || delivery.countable(futureSkewMillis)) {
            return true;
        }
        if (invalid != null) {
            invalid.inc();
            if (delivery.valid()) {
                future.inc();
            }
        }
        return false;
    }
}
