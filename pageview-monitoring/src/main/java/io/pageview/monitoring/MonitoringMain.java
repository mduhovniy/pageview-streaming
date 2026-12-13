package io.pageview.monitoring;

import io.pageview.common.Settings;
import io.pageview.common.store.ObjectStore;
import io.pageview.common.store.ObjectStoreSpec;
import io.pageview.monitoring.snapshot.LocalSources;
import io.pageview.monitoring.snapshot.SnapshotBuilder;

import java.time.Clock;

/**
 * {@code verify} (default): check the latest fixture and exit non-zero on a mismatch.
 * {@code watch}: recount recently closed minutes every {@code WATCH_INTERVAL_SECONDS} and expose gauges. With
 * {@code DASHBOARD_PORT} set it also publishes the dashboard snapshot and serves the read-only dashboard.
 */
public final class MonitoringMain {

    private MonitoringMain() {
    }

    public static void main(String[] args) throws Exception {
        Settings s = Settings.fromEnvironment(args);
        String command = args.length > 0 && !args[0].startsWith("--") ? args[0] : s.get("command", "verify");
        try (ObjectStore store = ObjectStoreSpec.fromSettings(s).open()) {
            switch (command) {
                case "verify" -> {
                    int failures = new FixtureVerifier(store, s.getSeconds("verify.timeout.seconds", 300), System.out)
                            .verify(s.get("run.id", null));
                    System.exit(failures == 0 ? 0 : 1);
                }
                case "watch" -> {
                    int lookback = s.getInt("watch.lookback.minutes", 10);
                    Watcher w = new Watcher(store, s.getSeconds("watch.interval.seconds", 15), lookback);
                    int dashboardPort = s.getInt("dashboard.port", 0);
                    if (dashboardPort > 0) {
                        int grace = s.getInt("grace.seconds", 5);
                        w.withSnapshots(new SnapshotBuilder(store,
                                new LocalSources.FlinkRest(s.get("flink.rest.url", "http://jobmanager:8081")),
                                new LocalSources.Prometheus(s.get("prometheus.url", "http://prometheus:9090")),
                                Clock.systemUTC(),
                                SnapshotBuilder.Options.forPipeline(lookback, grace, s.getInt("late.delay.minutes", 2), 30)));
                        w.serveDashboard(s.get("dashboard.bind", "127.0.0.1"), dashboardPort);
                    }
                    w.run(s.getInt("metrics.port", 9500));
                }
                default -> {
                    System.err.println("usage: verify | watch");
                    System.exit(2);
                }
            }
        }
    }
}
