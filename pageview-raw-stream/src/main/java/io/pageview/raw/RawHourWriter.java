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
import java.util.Arrays;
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
    private transient boolean warned;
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
    public void processElement(PageviewEnvelope event, Context ctx, Collector<String> out) throws Exception {
        if (containsLineBreak(event.value())) {
            multiline.inc();
            if (!warned) {
                warned = true;
                LOG.warn("skipped position={} reason=multiline_value", event.position());
            }
            return;
        }
        SourcePosition position = event.position();
        long hour = OutputLayout.hourStart(event.arrivalMillis());
        Long active = activeHour.value();
        if (active != null && hour < active) {
            // The arrival clock went back into a closed hour. Never reopen it in state; append to its object.
            regressions.inc();
            appendToClosedHour(hour, event.value(), position);
            return;
        }
        if (active != null && hour > active) {
            closeHour(active, out);
            active = null;
        }
        if (active == null) {
            activeHour.update(hour);
            ctx.timerService().registerEventTimeTimer(hour + OutputLayout.HOUR_MS);
            seedFromExistingObject(hour);
        }
        // Comparing different partitions or shards throws instead of mixing their offsets.
        if (maxSequence.value() != null && !position.isAfter(lastPosition())) {
            alreadyArchived.inc();
            return;
        }
        lines.add(line(event.value()));
        rememberPosition(position);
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

    private void rememberPosition(SourcePosition position) throws Exception {
        positionStream.update(position.stream());
        maxSequence.update(position.sequence());
    }

    private SourcePosition lastPosition() throws Exception {
        return new SourcePosition(positionStream.value(), maxSequence.value());
    }

    private static byte[] line(byte[] value) {
        byte[] line = Arrays.copyOf(value, value.length + 1);
        line[value.length] = '\n';
        return line;
    }

    /** A clock regression changes an earlier hour without disturbing the active buffer. */
    private void appendToClosedHour(long hour, byte[] value, SourcePosition position) {
        String key = OutputLayout.rawHourKey(hour);
        byte[] nextLine = line(value);
        // On a concurrent update, read the new bytes and check the position again before appending.
        for (int attempt = 0; attempt < 5; attempt++) {
            var existing = readHour(key);
            var last = existing.flatMap(object -> Publishers.storedPosition(object.info().metadata()));
            if (last.isPresent() && !position.isAfter(last.get())) {
                alreadyArchived.inc();
                return;
            }

            byte[] previous = existing.map(ObjectStore.StoredObject::body).orElseGet(() -> new byte[0]);
            byte[] body = Arrays.copyOf(previous, previous.length + nextLine.length);
            System.arraycopy(nextLine, 0, body, previous.length, nextLine.length);
            long count = existing.map(RawHourWriter::recordCount).orElse(0L) + 1;
            var metadata = Publishers.snapshotMetadata(body, position, count);
            boolean written = existing.isEmpty()
                    ? store.createIfAbsent(key, body, metadata)
                    : store.replaceIfMatch(key, body, metadata, existing.get().info().etag());
            if (written) {
                closedHourAppends.inc();
                LOG.info("raw closed hour {} extended at {} records={}", key, position, count);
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

    /** After a restart without state, extend the visible hour and skip positions already in the file. */
    private void seedFromExistingObject(long hour) throws Exception {
        String key = OutputLayout.rawHourKey(hour);
        var existing = readHour(key);
        if (existing.isEmpty() || existing.get().body().length == 0) {
            return;
        }
        var object = existing.get();
        lines.add(object.body());
        var stored = Publishers.storedPosition(object.info().metadata());
        if (stored.isPresent()) {
            rememberPosition(stored.get());
        }
        records.update(recordCount(object));
        seeded.inc();
        LOG.info("raw hour {} seeded from existing object: records={} max_position={}", key, records.value(),
                stored.map(Object::toString).orElse("unknown"));
    }

    private Optional<ObjectStore.StoredObject> readHour(String key) {
        var existing = store.get(key);
        if (existing.isPresent()) {
            byte[] body = existing.get().body();
            if (body.length > 0 && body[body.length - 1] != '\n') {
                throw new IllegalStateException("Existing raw object " + key + " does not end with a line feed");
            }
        }
        return existing;
    }

    private static long recordCount(ObjectStore.StoredObject object) {
        try {
            return Long.parseLong(object.info().metadata().getOrDefault(Publishers.META_RECORDS, "0"));
        } catch (NumberFormatException e) {
            return 0L;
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
        SourcePosition position = lastPosition();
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
