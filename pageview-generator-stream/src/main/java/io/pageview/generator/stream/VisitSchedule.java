package io.pageview.generator.stream;

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.runtime.state.FunctionInitializationContext;

import java.util.ArrayDeque;
import java.util.List;
import java.util.TreeMap;

/**
 * Plan each rate-limited source index a little ahead of delivery. Only an index in a completed
 * checkpoint may reach the sink. Restoring that checkpoint reuses the exact timestamp even if
 * processing time has moved on. The queue belongs to the sole generator subtask.
 */
final class VisitSchedule {
    private final ListState<Tuple2<Long, Long>> saved;
    private final ArrayDeque<Tuple2<Long, Long>> queue = new ArrayDeque<>();
    private final TreeMap<Long, Long> captured = new TreeMap<>();
    private final int capacity;
    private long committed = -1;

    /** {@code capacity} bounds the queue if checkpoints stop completing. */
    VisitSchedule(FunctionInitializationContext context, int capacity) throws Exception {
        this.capacity = capacity;
        saved = context.getOperatorStateStore().getListState(
                new ListStateDescriptor<>("visit-clock", Types.TUPLE(Types.LONG, Types.LONG)));
        for (var entry : saved.get()) {
            queue.addLast(entry);
            committed = entry.f0;
        }
    }

    void add(long index, long time) {
        if (queue.size() >= capacity) {
            throw new IllegalStateException("Checkpoints are not advancing. Visit schedule is full.");
        }
        queue.addLast(Tuple2.of(index, time));
    }

    void snapshot(long checkpointId) throws Exception {
        saved.update(List.copyOf(queue));
        captured.put(checkpointId, queue.isEmpty() ? committed : queue.getLast().f0);
    }

    void complete(long checkpointId) {
        Long through = captured.get(checkpointId);
        if (through != null) {
            committed = Math.max(committed, through);
        }
        captured.headMap(checkpointId, true).clear();
    }

    void abort(long checkpointId) {
        captured.remove(checkpointId);
    }

    Tuple2<Long, Long> poll(long now) {
        var first = queue.peekFirst();
        return first != null && first.f0 <= committed && first.f1 <= now ? queue.removeFirst() : null;
    }
}
