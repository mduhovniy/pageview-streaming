package io.pageview.agg;

import io.pageview.common.OutputLayout;

/** Event time selects the minute. Broker arrival time determines eligibility. Both are epoch milliseconds. */
public record VisitEvent(String postcode, long eventMillis, long arrivalMillis) {
    long minuteStart() {
        return OutputLayout.minuteStart(eventMillis);
    }
}
