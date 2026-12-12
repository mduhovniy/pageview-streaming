package io.pageview.monitoring;

import io.pageview.common.Settings;
import io.pageview.common.store.ObjectStore;
import io.pageview.common.store.ObjectStoreSpec;

/**
 * {@code verify} (default): check the latest fixture and exit non-zero on a mismatch.
 * {@code watch}: recount recently closed minutes every {@code WATCH_INTERVAL_SECONDS} and expose gauges.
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
                case "watch" -> new Watcher(store, s.getSeconds("watch.interval.seconds", 15),
                        s.getInt("watch.lookback.minutes", 10)).run(s.getInt("metrics.port", 9500));
                default -> {
                    System.err.println("usage: verify | watch");
                    System.exit(2);
                }
            }
        }
    }
}
