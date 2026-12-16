package io.pageview.agg;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.pageview.common.OutputLayout;
import io.pageview.common.store.ObjectStore;
import io.pageview.common.store.ObjectStoreSpec;
import io.pageview.common.store.Publishers;
import io.pageview.common.traffic.PostcodeCatalogue;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

/**
 * Writes one create-only object per populated minute: {@code agg/year=YYYY/day=MM-DD/hour=HH/minute-MM.ndjson}.
 * The write is synchronous; an unconfirmed write fails the job, which restores and republishes idempotently.
 */
public class MinutePublisher extends ProcessFunction<MinuteResult, String> {

    private static final Logger LOG = LoggerFactory.getLogger(MinutePublisher.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final ObjectStoreSpec spec;

    private transient ObjectStore store;
    private transient Counter published;
    private transient Counter identicalReplays;
    private transient Counter conflicts;
    private transient Counter rows;
    private transient volatile long lastMinute;
    private transient volatile long lastDelayMillis;
    private transient volatile long lastRows;
    private transient Map<String, Counter> byPostcode;

    public MinutePublisher(ObjectStoreSpec spec) {
        this.spec = spec;
    }

    @Override
    public void open(OpenContext openContext) {
        store = spec.open();
        var g = getRuntimeContext().getMetricGroup();
        published = g.counter("minutes_published");
        identicalReplays = g.counter("minute_identical_replays");
        conflicts = g.counter("minute_publish_conflicts");
        rows = g.counter("rows_published");
        g.gauge("last_published_minute_seconds", (Gauge<Long>) () -> lastMinute / 1000L);
        g.gauge("last_publication_delay_ms", (Gauge<Long>) () -> lastDelayMillis);
        g.gauge("last_minute_rows", (Gauge<Long>) () -> lastRows);
        byPostcode = new HashMap<>();
        // Start each series at zero so the first visits contribute to the dashboard range.
        for (String postcode : PostcodeCatalogue.postcodes()) {
            byPostcode.put(postcode, g.addGroup("postcode", postcode).counter("pageviews"));
        }
        byPostcode.put(OTHER, g.addGroup("postcode", OTHER).counter("pageviews"));
    }

    private static final String OTHER = "other";

    static String postcodeLabel(String postcode) {
        return PostcodeCatalogue.postcodes().contains(postcode) ? postcode : OTHER;
    }

    /** One JSON object per line, including a final newline. */
    static byte[] render(MinuteResult minute) {
        String windowStart = OutputLayout.isoSeconds(minute.minuteStart());
        var bytes = new ByteArrayOutputStream();
        try (var json = MAPPER.createGenerator(bytes)) {
            json.setRootValueSeparator(null);
            for (var entry : minute.counts().entrySet()) {
                json.writeStartObject();
                json.writeStringField("postcode", entry.getKey());
                json.writeStringField("window_start", windowStart);
                json.writeNumberField("pageviews", entry.getValue());
                json.writeEndObject();
                json.writeRaw('\n');
            }
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
        return bytes.toByteArray();
    }

    @Override
    public void processElement(MinuteResult minute, Context ctx, Collector<String> out) {
        String key = OutputLayout.aggMinuteKey(minute.minuteStart());
        int rowCount = minute.counts().size();
        var outcome = Publishers.createOnce(store, key, render(minute), rowCount);
        switch (outcome) {
            case CREATED -> {
                published.inc();
                rows.inc(rowCount);
                minute.counts().forEach((postcode, count) -> byPostcode.get(postcodeLabel(postcode)).inc(count));
            }
            case IDENTICAL_EXISTS -> identicalReplays.inc();
            case CONFLICT -> {
                conflicts.inc();
                LOG.error("minute object {} already exists with different content; original kept for diagnosis", key);
                return;
            }
        }
        lastMinute = minute.minuteStart();
        lastRows = rowCount;
        lastDelayMillis = Math.max(0, System.currentTimeMillis() - minute.cutoff());
        LOG.info("minute {} {} rows={} total={} publish_delay_ms={}", key, outcome, rowCount, minute.total(),
                lastDelayMillis);
        out.collect(key);
    }

    @Override
    public void close() {
        if (store != null) {
            store.close();
        }
    }
}
