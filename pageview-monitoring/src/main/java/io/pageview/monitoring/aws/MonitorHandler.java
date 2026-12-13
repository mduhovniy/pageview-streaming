package io.pageview.monitoring.aws;

import io.pageview.common.store.ObjectStore;
import io.pageview.common.store.ObjectStoreSpec;
import io.pageview.monitoring.snapshot.SnapshotBuilder;
import io.pageview.monitoring.snapshot.SnapshotPublisher;
import io.pageview.monitoring.snapshot.Sources;
import software.amazon.awssdk.regions.Region;

import java.time.Clock;
import java.util.Map;

/**
 * Monitor function: runs on S3 object notifications for {@code raw/} and {@code agg/} and on a fallback schedule.
 * The event body is ignored; every invocation recomputes the snapshot from the objects, so duplicate or reordered
 * notifications are harmless. Reserved concurrency 1 serializes runs; the publisher's ETag guard covers the rest.
 *
 * <p>Handler: {@code io.pageview.monitoring.aws.MonitorHandler::handleRequest}.
 */
public final class MonitorHandler {

    private final ObjectStore store;
    private final Sources.HealthSource health;
    private final Sources.CounterSource counters;
    private final Clock clock;
    private final SnapshotBuilder.Options options;

    public MonitorHandler() {
        this(System.getenv());
    }

    MonitorHandler(Map<String, String> env) {
        this(store(env), env);
    }

    private MonitorHandler(ObjectStore store, Map<String, String> env) {
        Region region = Region.of(env.getOrDefault("AWS_REGION", "eu-west-1"));
        Map<String, String> apps = AwsSources.applications(env);
        this.store = store;
        this.health = new AwsSources.ManagedFlink(region, apps);
        this.counters = new AwsSources.CloudWatchCounters(region, apps.get("aggregation"),
                env.get("STREAM_NAME"), apps.get("generator"));
        this.clock = Clock.systemUTC();
        this.options = options(env);
    }

    MonitorHandler(ObjectStore store, Sources.HealthSource health, Sources.CounterSource counters, Clock clock,
                   SnapshotBuilder.Options options) {
        this.store = store;
        this.health = health;
        this.counters = counters;
        this.clock = clock;
        this.options = options;
    }

    static SnapshotBuilder.Options options(Map<String, String> env) {
        int grace = Integer.parseInt(env.getOrDefault("GRACE_SECONDS", "5"));
        int delay = Integer.parseInt(env.getOrDefault("LATE_DELAY_MINUTES", "2"));
        return SnapshotBuilder.Options.forPipeline(10, grace, delay, 45);
    }

    /** The output bucket in the function's own region. */
    static ObjectStore store(Map<String, String> env) {
        return new ObjectStoreSpec(requireBucketUri(env), null, env.getOrDefault("AWS_REGION", "eu-west-1"), false).open();
    }

    static String requireBucketUri(Map<String, String> env) {
        String bucket = env.get("OUTPUT_BUCKET");
        if (bucket == null || !bucket.matches("[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]")) {
            throw new IllegalArgumentException("OUTPUT_BUCKET must be an S3 bucket name");
        }
        return "s3://" + bucket + "/";
    }

    public Map<String, Object> handleRequest(Map<String, Object> event) throws Exception {
        SnapshotPublisher.Outcome o = SnapshotPublisher.publish(store,
                new SnapshotBuilder(store, health, counters, clock, options).build());
        return Map.of("outcome", o.name());
    }
}
