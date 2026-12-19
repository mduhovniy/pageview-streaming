package io.pageview.monitoring;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.pageview.common.OutputLayout;
import io.pageview.monitoring.snapshot.SnapshotBuilder;
import io.pageview.monitoring.snapshot.SnapshotPublisher;
import io.pageview.monitoring.store.ObjectStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;

/**
 * One monitoring refresh: recount new parts within the budget, then build and publish the snapshot. While a cold
 * cache is still catching up the last complete snapshot stays visible. Every run records what it did, or the
 * stage and exception that stopped it, in the private {@code monitor/status.json}.
 */
public final class Refresh {

    public static final String STATUS_KEY = "monitor/status.json";
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Logger LOG = LoggerFactory.getLogger(Refresh.class);

    /** {@code state} is ok, catching_up or failed. {@code result} is null if the recount failed. */
    public record Outcome(String state, DuckChecks.Result result, long durationMillis) {
    }

    private Refresh() {
    }

    public static Outcome run(ObjectStore store, SnapshotBuilder snapshots, DuckChecks.Budget budget) throws Exception {
        long started = System.currentTimeMillis();
        long now = snapshots.now();
        String stage = "recount";
        DuckChecks.Result result = null;
        try {
            try (var duck = new DuckChecks()) {
                result = duck.read(store, now, snapshots.lookbackMinutes(), budget);
            }
            if (result.complete()) {
                stage = "snapshot";
                var snapshot = snapshots.build(now, result.minutes());
                stage = "publish";
                SnapshotPublisher.publish(store, snapshot);
            }
            var outcome = new Outcome(result.complete() ? "ok" : "catching_up", result, System.currentTimeMillis() - started);
            writeStatus(store, outcome, null, null);
            return outcome;
        } catch (Exception e) {
            writeStatus(store, new Outcome("failed", result, System.currentTimeMillis() - started), stage, e);
            throw e;
        }
    }

    private static void writeStatus(ObjectStore store, Outcome outcome, String stage, Exception error) {
        try {
            ObjectNode status = MAPPER.createObjectNode()
                    .put("generated_at", OutputLayout.isoSeconds(System.currentTimeMillis()))
                    .put("state", outcome.state())
                    .put("duration_ms", outcome.durationMillis());
            if (error != null) {
                status.put("failed_stage", stage).put("error", error.getClass().getName() + ": " + error.getMessage());
            }
            var r = outcome.result();
            if (r != null) {
                status.put("parts_listed", r.partsListed()).put("parts_fetched", r.partsFetched())
                        .put("bytes_fetched", r.bytesFetched()).put("largest_part_bytes", r.largestPart())
                        .put("cache_saved", r.cacheSaved());
            }
            Runtime rt = Runtime.getRuntime();
            status.put("heap_used_bytes", rt.totalMemory() - rt.freeMemory()).put("heap_max_bytes", rt.maxMemory());
            status.put("temp_free_bytes", new java.io.File(System.getProperty("java.io.tmpdir")).getUsableSpace());
            Long age = snapshotAgeSeconds(store);
            if (age != null) {
                status.put("snapshot_age_seconds", age);
            }
            store.put(STATUS_KEY, MAPPER.writeValueAsBytes(status));
        } catch (Exception e) {
            LOG.warn("could not record monitor status: {}", e.toString());
        }
    }

    /** Seconds since the visible snapshot was generated, or null without one. */
    public static Long snapshotAgeSeconds(ObjectStore store) {
        return store.head(SnapshotPublisher.KEY)
                .map(info -> info.metadata().get("generated-at"))
                .map(generated -> (System.currentTimeMillis() - Instant.parse(generated).toEpochMilli()) / 1000)
                .orElse(null);
    }
}
