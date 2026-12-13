package io.pageview.raw;

import io.pageview.common.OutputLayout;
import io.pageview.common.flink.PageviewEnvelope;
import io.pageview.common.stream.SourcePosition;
import io.pageview.common.store.ObjectStore;
import io.pageview.common.store.ObjectStoreSpec;
import io.pageview.common.store.Publishers;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.streaming.api.TimeDomain;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;

/**
 * Archives original value bytes into one NDJSON object per UTC arrival hour.
 *
 * <p>Single writer (constant key) with one active hour buffer in checkpointed state. Every
 * {@code refreshInterval} the current hour's object is replaced if new visits arrived. When arrival time passes
 * the hour end (or a record for a later hour arrives) the hour is flushed one last time and dropped from state.
 * Values are copied byte-for-byte plus one LF. A value containing CR or LF cannot be framed as one NDJSON line,
 * so it is counted and skipped rather than altered.
 *
 * <p>Every object records its stream and highest source position. Positions are compared numerically within one
 * partition or shard, never as {@code long} and never across streams. A record whose arrival clock went back into
 * an already closed hour is appended to that hour's object with the same guard, leaving the current hour intact.
 */
public class RawHourWriter extends KeyedProcessFunction<Integer, PageviewEnvelope, String> {

    private static final Logger LOG = LoggerFactory.getLogger(RawHourWriter.class);

    private final ObjectStoreSpec spec;
    private final long refreshMillis;

    private transient ObjectStore store;
    private transient ListState<byte[]> lines;
    private transient ValueState<Long> activeHour;
    private transient ValueState<String> positionStream;
    private transient ValueState<String> maxSequence;
    /** Kafka offset state written before the transport adapters; migrated on first use, then cleared. */
    private transient ValueState<Long> legacyMaxOffset;
    private transient ValueState<Long> records;
    private transient ValueState<Long> dirtySince;

    private transient Counter appended;
    private transient Counter multiline;
    private transient Counter regressions;
    private transient Counter snapshotWrites;
    private transient Counter snapshotSkips;
    private transient Counter hoursClosed;
    private transient Counter seeded;
    private transient Counter alreadyArchived;
    private transient Counter closedHourAppends;
    private transient volatile long dirtySinceMirror;
    private transient volatile long lastPublishMillis;

    public RawHourWriter(ObjectStoreSpec spec, Duration refreshInterval) {
        this.spec = spec;
        this.refreshMillis = refreshInterval.toMillis();
    }

    @Override
    public void open(OpenContext openContext) {
        store = spec.open();
        var rc = getRuntimeContext();
        lines = rc.getListState(new ListStateDescriptor<>("hour-lines", PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO));
        activeHour = rc.getState(new ValueStateDescriptor<>("active-hour", Types.LONG));
        positionStream = rc.getState(new ValueStateDescriptor<>("position-stream", Types.STRING));
        maxSequence = rc.getState(new ValueStateDescriptor<>("max-sequence", Types.STRING));
        legacyMaxOffset = rc.getState(new ValueStateDescriptor<>("max-offset", Types.LONG));
        records = rc.getState(new ValueStateDescriptor<>("records", Types.LONG));
        dirtySince = rc.getState(new ValueStateDescriptor<>("dirty-since", Types.LONG));
        var g = rc.getMetricGroup();
        appended = g.counter("raw_records_appended");
        multiline = g.counter("raw_multiline_rejected");
        regressions = g.counter("raw_clock_regressions");
        snapshotWrites = g.counter("raw_snapshot_writes");
        snapshotSkips = g.counter("raw_snapshot_skipped_newer_exists");
        hoursClosed = g.counter("raw_hours_closed");
        seeded = g.counter("raw_hours_seeded_from_existing");
        alreadyArchived = g.counter("raw_records_already_archived");
        closedHourAppends = g.counter("raw_closed_hour_appends");
        g.gauge("raw_unpublished_age_ms", (Gauge<Long>) () ->
                dirtySinceMirror == 0 ? 0L : Math.max(0, System.currentTimeMillis() - dirtySinceMirror));
        g.gauge("raw_last_publish_timestamp_seconds", (Gauge<Long>) () -> lastPublishMillis / 1000L);
    }

    @Override
    public void processElement(PageviewEnvelope e, Context ctx, Collector<String> out) throws Exception {
        if (containsLineBreak(e.value)) {
            multiline.inc();
            LOG.warn("skipped position={} reason=multiline_value", e.position());
            return;
        }
        SourcePosition position = e.position();
        long hour = OutputLayout.hourStart(e.arrivalMillis);
        Long active = activeHour.value();
        if (active != null && hour < active) {
            // The arrival clock went back into a closed hour. Never reopen it in state; append to its object.
            regressions.inc();
            appendToClosedHour(hour, e.value, position);
            return;
        }
        if (active != null && hour > active) {
            closeHour(active, out);
            active = null;
        }
        if (active == null) {
            activeHour.update(hour);
            ctx.timerService().registerEventTimeTimer(hour + OutputLayout.HOUR_MS);
            seedFromExistingObject(hour, position.stream());
        }
        Optional<SourcePosition> archivedUpTo = archivedPosition(position.stream());
        // Throws on a different stream: switching transports needs clean state and a fresh output prefix.
        if (archivedUpTo.isPresent() && !position.isAfter(archivedUpTo.get())) {
            // Already in the hour object we seeded from (a restart without this job's state).
            alreadyArchived.inc();
            return;
        }
        lines.add(line(e.value));
        positionStream.update(position.stream());
        maxSequence.update(position.sequence());
        Long n = records.value();
        records.update(n == null ? 1L : n + 1);
        appended.inc();
        if (dirtySince.value() == null) {
            long now = ctx.timerService().currentProcessingTime();
            dirtySince.update(now);
            dirtySinceMirror = now;
            ctx.timerService().registerProcessingTimeTimer(now + refreshMillis);
        }
    }

    private Optional<SourcePosition> archivedPosition(String stream) throws Exception {
        Long legacy = legacyMaxOffset.value();
        if (legacy != null) {
            // Restored from a savepoint taken before the adapters: a Kafka offset of this job's own partition.
            legacyMaxOffset.clear();
            if (maxSequence.value() == null && stream.startsWith("kafka:")) {
                positionStream.update(stream);
                maxSequence.update(Long.toString(legacy));
            }
        }
        String seq = maxSequence.value();
        return seq == null ? Optional.empty() : Optional.of(new SourcePosition(positionStream.value(), seq));
    }

    private static byte[] line(byte[] value) {
        byte[] line = new byte[value.length + 1];
        System.arraycopy(value, 0, line, 0, value.length);
        line[value.length] = '\n';
        return line;
    }

    /**
     * Guarded append to the object of an earlier hour. The record is skipped when that object already holds its
     * position; otherwise the extended body replaces the object only if its ETag is unchanged.
     */
    private void appendToClosedHour(long hour, byte[] value, SourcePosition position) {
        String key = OutputLayout.rawHourKey(hour);
        for (int attempt = 1; attempt <= 5; attempt++) {
            Optional<ObjectStore.StoredObject> existing = store.get(key);
            if (existing.isEmpty()) {
                Map<String, String> meta = Map.of(Publishers.META_SHA256, io.pageview.common.Digests.sha256Hex(line(value)),
                        Publishers.META_SOURCE, position.stream(), Publishers.META_MAX_SEQUENCE, position.sequence(),
                        Publishers.META_RECORDS, "1");
                if (store.createIfAbsent(key, line(value), meta)) {
                    closedHourAppends.inc();
                    LOG.info("raw closed hour {} created by a regressed arrival at {}", key, position);
                    return;
                }
                continue;
            }
            ObjectStore.StoredObject obj = existing.get();
            Optional<SourcePosition> stored = Publishers.storedPosition(obj.info().metadata(), position.stream());
            if (stored.isPresent() && !position.isAfter(stored.get())) {
                alreadyArchived.inc();
                return;
            }
            byte[] body = obj.body();
            if (body.length > 0 && body[body.length - 1] != '\n') {
                throw new IllegalStateException("Existing raw object " + key + " does not end with a line feed");
            }
            byte[] extended = new byte[body.length + value.length + 1];
            System.arraycopy(body, 0, extended, 0, body.length);
            System.arraycopy(line(value), 0, extended, body.length, value.length + 1);
            long n = parseLong(obj.info().metadata().get(Publishers.META_RECORDS), 0L) + 1;
            Map<String, String> meta = Map.of(Publishers.META_SHA256, io.pageview.common.Digests.sha256Hex(extended),
                    Publishers.META_SOURCE, position.stream(), Publishers.META_MAX_SEQUENCE, position.sequence(),
                    Publishers.META_RECORDS, Long.toString(n));
            if (store.replaceIfMatch(key, extended, meta, obj.info().etag())) {
                closedHourAppends.inc();
                LOG.info("raw closed hour {} extended by a regressed arrival at {} records={}", key, position, n);
                return;
            }
        }
        throw new IllegalStateException("Could not append to closed raw hour " + key);
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<String> out) throws Exception {
        Long active = activeHour.value();
        if (active == null) {
            return;
        }
        if (ctx.timeDomain() == TimeDomain.EVENT_TIME) {
            if (timestamp == active + OutputLayout.HOUR_MS) {
                closeHour(active, out);
            }
        } else if (dirtySince.value() != null) {
            publish(active, out);
        }
    }

    /**
     * Opening an hour whose object already exists means this writer has no buffer for data it published before,
     * for example after a restart without its checkpoint. Start from the published bytes instead of an empty
     * buffer, so the next snapshot extends the object rather than replacing it. Single partition or shard: its
     * positions order the whole stream.
     */
    private void seedFromExistingObject(long hour, String stream) throws Exception {
        String key = OutputLayout.rawHourKey(hour);
        var existing = store.get(key);
        if (existing.isEmpty() || existing.get().body().length == 0) {
            return;
        }
        byte[] body = existing.get().body();
        if (body[body.length - 1] != '\n') {
            throw new IllegalStateException("Existing raw object " + key + " does not end with a line feed");
        }
        var meta = existing.get().info().metadata();
        lines.add(body);
        Optional<SourcePosition> stored = Publishers.storedPosition(meta, stream);
        legacyMaxOffset.clear();
        if (stored.isPresent()) {
            positionStream.update(stored.get().stream());
            maxSequence.update(stored.get().sequence());
        }
        records.update(parseLong(meta.get(Publishers.META_RECORDS), 0L));
        seeded.inc();
        LOG.info("raw hour {} seeded from existing object: records={} max_position={}", key, records.value(),
                stored.map(Object::toString).orElse("unknown"));
    }

    private static long parseLong(String v, long dflt) {
        try {
            return v == null ? dflt : Long.parseLong(v);
        } catch (NumberFormatException e) {
            return dflt;
        }
    }

    private void closeHour(long hour, Collector<String> out) throws Exception {
        if (dirtySince.value() != null) {
            publish(hour, out);
        }
        lines.clear();
        activeHour.clear();
        positionStream.clear();
        maxSequence.clear();
        legacyMaxOffset.clear();
        records.clear();
        dirtySince.clear();
        dirtySinceMirror = 0;
        hoursClosed.inc();
    }

    private void publish(long hour, Collector<String> out) throws Exception {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        for (byte[] l : lines.get()) {
            bos.write(l);
        }
        String key = OutputLayout.rawHourKey(hour);
        SourcePosition position = new SourcePosition(positionStream.value(), maxSequence.value());
        long n = records.value();
        Publishers.SnapshotOutcome outcome = Publishers.publishSnapshot(store, key, bos.toByteArray(), position, n);
        if (outcome == Publishers.SnapshotOutcome.SKIPPED_NEWER_EXISTS) {
            snapshotSkips.inc();
        } else {
            snapshotWrites.inc();
        }
        dirtySince.clear();
        dirtySinceMirror = 0;
        lastPublishMillis = System.currentTimeMillis();
        LOG.info("raw snapshot {} {} records={} max_position={}", key, outcome, n, position);
        out.collect(key);
    }

    static boolean containsLineBreak(byte[] value) {
        for (byte b : value) {
            if (b == '\n' || b == '\r') {
                return true;
            }
        }
        return false;
    }

    @Override
    public void close() {
        if (store != null) {
            store.close();
        }
    }
}
