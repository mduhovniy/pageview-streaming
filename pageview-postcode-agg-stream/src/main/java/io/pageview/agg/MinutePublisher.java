package io.pageview.agg;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.pageview.common.OutputLayout;
import io.pageview.common.store.ObjectStore;
import io.pageview.common.store.ObjectStoreSpec;
import io.pageview.common.store.Publishers;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import io.pageview.common.traffic.PostcodeCatalogue;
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
    private transient Map<String, Counter> byDistrict;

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
        byDistrict = new HashMap<>();
        // Register every label at zero, so a rate over any dashboard range also sees each district's first visits.
        for (String d : PostcodeCatalogue.standard().districts()) {
            byDistrict.put(d, g.addGroup("postcode", d).counter("pageviews"));
        }
        byDistrict.put(OTHER_DISTRICT, g.addGroup("postcode", OTHER_DISTRICT).counter("pageviews"));
    }

    /** Catalogue district for the metric label, or {@code other}. Arbitrary payload text never becomes a label. */
    static String districtLabel(String postcode) {
        return PostcodeCatalogue.standard().district(postcode).orElse(OTHER_DISTRICT);
    }

    static final String OTHER_DISTRICT = "other";

    /** Counts published live pageviews per district, once per minute object that this job created. */
    private void countByDistrict(MinuteResult r) {
        for (int i = 0; i < r.postcodes.length; i++) {
            String label = districtLabel(r.postcodes[i]);
            byDistrict.get(label).inc(r.counts[i]);
        }
    }

    /** Canonical bytes: one JSON row per postcode, ascending by postcode, LF-terminated. */
    public static byte[] render(MinuteResult r) {
        String windowStart = OutputLayout.isoSeconds(r.minuteStart);
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try {
            for (int i = 0; i < r.postcodes.length; i++) {
                try (JsonGenerator g = MAPPER.createGenerator(bos)) {
                    g.configure(JsonGenerator.Feature.AUTO_CLOSE_TARGET, false);
                    g.writeStartObject();
                    g.writeStringField("postcode", r.postcodes[i]);
                    g.writeStringField("window_start", windowStart);
                    g.writeNumberField("pageviews", r.counts[i]);
                    g.writeEndObject();
                }
                bos.write('\n');
            }
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
        return bos.toByteArray();
    }

    @Override
    public void processElement(MinuteResult r, Context ctx, Collector<String> out) {
        String key = OutputLayout.aggMinuteKey(r.minuteStart);
        Publishers.CreateOutcome outcome = Publishers.createOnce(store, key, render(r), r.postcodes.length);
        switch (outcome) {
            case CREATED -> {
                published.inc();
                rows.inc(r.postcodes.length);
                countByDistrict(r);
            }
            case IDENTICAL_EXISTS -> identicalReplays.inc();
            case CONFLICT -> {
                conflicts.inc();
                LOG.error("minute object {} already exists with different content; original kept for diagnosis", key);
                return;
            }
        }
        lastMinute = r.minuteStart;
        lastRows = r.postcodes.length;
        lastDelayMillis = Math.max(0, System.currentTimeMillis() - r.cutoff);
        LOG.info("minute {} {} rows={} total={} publish_delay_ms={}", key, outcome, r.postcodes.length, r.total(),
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
