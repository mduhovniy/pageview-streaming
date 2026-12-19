package io.pageview.monitoring.aws;

import io.pageview.common.Settings;
import io.pageview.monitoring.DuckChecks;
import io.pageview.monitoring.Refresh;
import io.pageview.monitoring.snapshot.SnapshotBuilder;
import io.pageview.monitoring.store.ObjectStore;
import io.pageview.monitoring.store.ObjectStoreSpec;

import java.time.Clock;
import java.util.Map;

/** A scheduled invocation refreshes the part cache and publishes the latest complete dashboard. */
public final class MonitorHandler {
    private final ObjectStore store;
    private final SnapshotBuilder snapshots;
    private final DuckChecks.Budget budget;

    public MonitorHandler() {
        var settings = Settings.of(System.getenv());
        var sources = new AwsSources(settings);
        store = store(settings);
        snapshots = new SnapshotBuilder(sources, sources, Clock.systemUTC(), options(settings));
        budget = new DuckChecks.Budget(settings.getLong("MAX_FETCH_BYTES", 256L << 20),
                settings.getSeconds("MAX_FETCH_SECONDS", 30));
    }

    MonitorHandler(ObjectStore store, SnapshotBuilder snapshots, DuckChecks.Budget budget) {
        this.store = store;
        this.snapshots = snapshots;
        this.budget = budget;
    }

    static SnapshotBuilder.Options options(Settings settings) {
        return SnapshotBuilder.Options.forPipeline(10, settings.getInt("GRACE_SECONDS", 5),
                settings.getInt("LATE_DELAY_MINUTES", 2), 45, settings.getInt("RAW_CHECKPOINT_SECONDS", 60));
    }

    static ObjectStore store(Settings settings) {
        String bucket = settings.require("OUTPUT_BUCKET");
        if (!bucket.matches("[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]")) {
            throw new IllegalArgumentException("OUTPUT_BUCKET must be an S3 bucket name");
        }
        return new ObjectStoreSpec("s3://" + bucket + "/", null, settings.get("AWS_REGION", "eu-west-1"), false).open();
    }

    public Map<String, Object> handleRequest(Map<String, Object> event) throws Exception {
        var outcome = Refresh.run(store, snapshots, budget);
        var result = outcome.result();
        return Map.of("state", outcome.state(), "parts_fetched", result.partsFetched(),
                "bytes_fetched", result.bytesFetched(), "duration_ms", outcome.durationMillis());
    }
}
