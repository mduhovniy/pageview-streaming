package io.pageview.agg;

import java.util.Arrays;

/**
 * Final live counts for one UTC minute: postcodes in ascending order with their counts. Parallel arrays keep
 * this a Flink POJO without generic collections.
 */
public class MinuteResult {

    public long minuteStart;
    public long cutoff;
    public String[] postcodes;
    public long[] counts;

    public MinuteResult() {
    }

    public MinuteResult(long minuteStart, long cutoff, String[] postcodes, long[] counts) {
        this.minuteStart = minuteStart;
        this.cutoff = cutoff;
        this.postcodes = postcodes;
        this.counts = counts;
    }

    public long total() {
        return Arrays.stream(counts).sum();
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof MinuteResult r && r.minuteStart == minuteStart && r.cutoff == cutoff
                && Arrays.equals(r.postcodes, postcodes) && Arrays.equals(r.counts, counts);
    }

    @Override
    public int hashCode() {
        return Long.hashCode(minuteStart);
    }

    @Override
    public String toString() {
        StringBuilder b = new StringBuilder("MinuteResult{" + minuteStart);
        for (int i = 0; i < postcodes.length; i++) {
            b.append(", ").append(postcodes[i]).append('=').append(counts[i]);
        }
        return b.append('}').toString();
    }
}
