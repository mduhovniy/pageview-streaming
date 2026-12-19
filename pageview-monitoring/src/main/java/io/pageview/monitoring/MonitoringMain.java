package io.pageview.monitoring;

import io.pageview.common.Settings;
import io.pageview.monitoring.snapshot.LocalSources;
import io.pageview.monitoring.snapshot.SnapshotBuilder;
import io.pageview.monitoring.store.ObjectStore;
import io.pageview.monitoring.store.ObjectStoreSpec;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;

import java.time.Clock;
import java.time.Duration;
import java.util.Map;

/**
 * {@code verify} (default): send a probe minute through Kafka and both jobs, exit non-zero on a mismatch.
 * {@code watch}: refresh the cached recount every {@code WATCH_INTERVAL_SECONDS}, expose gauges and publish the
 * dashboard snapshot. With {@code DASHBOARD_PORT} set it also serves the read-only dashboard.
 */
public final class MonitoringMain {

    private MonitoringMain() {
    }

    public static void main(String[] args) throws Exception {
        Settings s = Settings.fromEnvironment();
        String command = args.length > 0 ? args[0] : "verify";
        try (ObjectStore store = ObjectStoreSpec.fromSettings(s).open()) {
            switch (command) {
                case "verify" -> {
                    Map<String, Object> config = Map.of(
                            ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, s.require("kafka.bootstrap.servers"),
                            ProducerConfig.ACKS_CONFIG, "all",
                            ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true,
                            ProducerConfig.CLIENT_ID_CONFIG, "pageview-verify");
                    try (var producer = new KafkaProducer<>(config, new ByteArraySerializer(), new ByteArraySerializer())) {
                        Duration grace = Duration.ofSeconds(s.getInt("grace.seconds", 5));
                        var verifier = new ProbeVerifier(store, producer, s.get("kafka.topic", "pageviews"),
                                s.getInt("kafka.partitions", 3), grace);
                        long timeout = s.getLong("verify.timeout.seconds", ProbeVerifier.defaultTimeout(grace).toSeconds());
                        if (!verifier.verify(Duration.ofSeconds(timeout))) {
                            System.exit(1);
                        }
                    }
                }
                case "watch" -> {
                    int lookback = s.getInt("watch.lookback.minutes", 10);
                    var prometheus = new LocalSources.Prometheus(s.get("prometheus.url", "http://prometheus:9090"));
                    var snapshots = new SnapshotBuilder(
                            new LocalSources.FlinkRest(s.get("flink.rest.url", "http://jobmanager:8081")),
                            prometheus, Clock.systemUTC(),
                            SnapshotBuilder.Options.forPipeline(lookback, s.getInt("grace.seconds", 5),
                                    s.getInt("late.delay.minutes", 2), 30, s.getInt("raw.checkpoint.seconds", 60)));
                    var budget = new DuckChecks.Budget(s.getLong("watch.max.fetch.bytes", 1L << 30),
                            s.getSeconds("watch.max.fetch.seconds", 60));
                    Watcher w = new Watcher(store, snapshots, budget, s.getSeconds("watch.interval.seconds", 15));
                    int dashboardPort = s.getInt("dashboard.port", 0);
                    if (dashboardPort > 0) {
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
