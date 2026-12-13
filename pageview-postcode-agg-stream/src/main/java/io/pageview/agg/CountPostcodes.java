package io.pageview.agg;

import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.streaming.api.functions.windowing.WindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;

/** Each minute stores one counter per postcode. Individual visits are never buffered. */
final class CountPostcodes implements AggregateFunction<VisitEvent, Map<String, Long>, Map<String, Long>> {

    @Override
    public Map<String, Long> createAccumulator() {
        return new HashMap<>();
    }

    @Override
    public Map<String, Long> add(VisitEvent visit, Map<String, Long> counts) {
        counts.merge(visit.postcode, 1L, Long::sum);
        return counts;
    }

    @Override
    public Map<String, Long> getResult(Map<String, Long> counts) {
        return counts;
    }

    @Override
    public Map<String, Long> merge(Map<String, Long> left, Map<String, Long> right) {
        right.forEach((postcode, count) -> left.merge(postcode, count, Long::sum));
        return left;
    }

    /** Flink passes the single aggregate for this window. Sort once, when the minute closes. */
    record ToMinute(long graceMillis) implements WindowFunction<Map<String, Long>, MinuteResult, Long, TimeWindow> {
        @Override
        public void apply(Long start, TimeWindow window, Iterable<Map<String, Long>> result, Collector<MinuteResult> out) {
            var sorted = new TreeMap<>(result.iterator().next());
            out.collect(new MinuteResult(start, window.getEnd() + graceMillis,
                    sorted.keySet().toArray(String[]::new),
                    sorted.values().stream().mapToLong(Long::longValue).toArray()));
        }
    }
}
