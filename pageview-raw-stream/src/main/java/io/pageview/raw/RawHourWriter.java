package io.pageview.raw;

import io.pageview.common.OutputLayout;
import io.pageview.common.flink.KafkaEnvelope;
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

/**
 * Archives original value bytes into one NDJSON object per UTC broker-arrival hour.
 *
 * <p>Single writer (constant key) with one active hour buffer in checkpointed state. Every
 * {@code refreshInterval} the current hour's object is replaced if new visits arrived. When broker time passes
 * the hour end (or a record for a later hour arrives) the hour is flushed one last time and dropped from state.
 * Values are copied byte-for-byte plus one LF. A value containing CR or LF cannot be framed as one NDJSON line,
 * so it is counted and skipped rather than altered.
 */
public class RawHourWriter extends KeyedProcessFunction<Integer, KafkaEnvelope, String> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(RawHourWriter.class);

    private final ObjectStoreSpec spec;
    private final long refreshMillis;

    private transient ObjectStore store;
    private transient ListState<byte[]> lines;
    private transient ValueState<Long> activeHour;
    private transient ValueState<Long> maxOffset;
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
    private transient volatile long dirtySinceMirror;
    private transient volatile long lastPublishMillis;
    private transient volatile long lastPublishedOffset;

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
        maxOffset = rc.getState(new ValueStateDescriptor<>("max-offset", Types.LONG));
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
        g.gauge("raw_unpublished_age_ms", (Gauge<Long>) () ->
                dirtySinceMirror == 0 ? 0L : Math.max(0, System.currentTimeMillis() - dirtySinceMirror));
        g.gauge("raw_last_publish_timestamp_seconds", (Gauge<Long>) () -> lastPublishMillis / 1000L);
        g.gauge("raw_last_published_offset", (Gauge<Long>) () -> lastPublishedOffset);
    }

    @Override
    public void processElement(KafkaEnvelope e, Context ctx, Collector<String> out) throws Exception {
        if (containsLineBreak(e.value)) {
            multiline.inc();
            LOG.warn("skipped offset={} reason=multiline_value", e.offset);
            return;
        }
        long hour = OutputLayout.hourStart(e.brokerTimestamp);
        Long active = activeHour.value();
        if (active != null && hour < active) {
            // Broker clock went backwards across an hour: keep it in the open hour, never reopen a closed one.
            regressions.inc();
            hour = active;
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
        Long archivedUpTo = maxOffset.value();
        if (archivedUpTo != null && e.offset <= archivedUpTo) {
            // Already in the hour object we seeded from (a restart without this job's state).
            alreadyArchived.inc();
            return;
        }
        byte[] line = new byte[e.value.length + 1];
        System.arraycopy(e.value, 0, line, 0, e.value.length);
        line[e.value.length] = '\n';
        lines.add(line);
        maxOffset.update(e.offset);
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
     * buffer, so the next snapshot extends the object rather than replacing it. Single partition: offsets order
     * the whole topic.
     */
    private void seedFromExistingObject(long hour) throws Exception {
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
        maxOffset.update(parseLong(meta.get(Publishers.META_MAX_OFFSET), -1L));
        records.update(parseLong(meta.get(Publishers.META_RECORDS), 0L));
        seeded.inc();
        LOG.info("raw hour {} seeded from existing object: records={} max_offset={}", key, records.value(),
                maxOffset.value());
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
        maxOffset.clear();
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
        long offset = maxOffset.value();
        long n = records.value();
        Publishers.SnapshotOutcome outcome = Publishers.publishSnapshot(store, key, bos.toByteArray(), offset, n);
        if (outcome == Publishers.SnapshotOutcome.SKIPPED_NEWER_EXISTS) {
            snapshotSkips.inc();
        } else {
            snapshotWrites.inc();
        }
        dirtySince.clear();
        dirtySinceMirror = 0;
        lastPublishMillis = System.currentTimeMillis();
        lastPublishedOffset = offset;
        LOG.info("raw snapshot {} {} records={} max_offset={}", key, outcome, n, offset);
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
