package io.pageview.agg;

import io.pageview.common.flink.PageviewEnvelope;

/** Spread a hot postcode over 64 buckets. Flink keeps one running count per key and minute. */
public record PostcodeCount(String postcode, int bucket, long count) {
    static PostcodeCount one(PageviewEnvelope visit) {
        return new PostcodeCount(visit.postcode(), Math.floorMod(visit.eventId().hashCode(), 64), 1);
    }

    PostcodeCount plus(PostcodeCount other) {
        return new PostcodeCount(postcode, bucket, count + other.count);
    }
}
