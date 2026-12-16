package io.pageview.agg;

import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;

/** A closed window. Sorting once here makes the NDJSON identical on replay. */
public record MinuteResult(long minuteStart, long cutoff, Map<String, Long> counts) {

    public MinuteResult {
        counts = Collections.unmodifiableMap(new TreeMap<>(counts));
    }

    public long total() {
        return counts.values().stream().mapToLong(Long::longValue).sum();
    }
}
