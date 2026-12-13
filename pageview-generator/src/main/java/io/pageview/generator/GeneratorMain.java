package io.pageview.generator;

import io.pageview.common.OutputLayout;
import io.pageview.common.PageviewContract;
import io.pageview.common.Settings;
import io.pageview.common.store.ObjectStore;
import io.pageview.common.store.ObjectStoreSpec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Map;
import java.util.UUID;

/** Kafka setup and the one-minute local fixture. Flink generates the continuous stream. */
public final class GeneratorMain {
    private static final Logger LOG = LoggerFactory.getLogger(GeneratorMain.class);

    private GeneratorMain() {
    }

    public static void main(String[] args) throws Exception {
        Settings settings = Settings.fromEnvironment(args);
        Map<String, String> props = settings.withPrefix("kafka.property");
        switch (settings.require("command")) {
            case "topic-init" -> TopicInit.run(settings, props);
            case "fixture" -> runFixture(settings, props);
            default -> throw new IllegalArgumentException("COMMAND must be topic-init or fixture");
        }
    }

    private static void runFixture(Settings settings, Map<String, String> props) throws Exception {
        String runId = settings.get("run.id", "fixture-" + UUID.randomUUID());
        long seed = settings.getLong("seed", 1);
        var plan = FixturePlan.plan(System.currentTimeMillis(), settings.getSeconds("grace.seconds", 5).toMillis(), seed);
        LOG.info("fixture run_id={} minute={} cutoff={}", runId, OutputLayout.isoSeconds(plan.minuteStartMillis()),
                OutputLayout.isoSeconds(plan.cutoffMillis()));

        var acked = new ArrayList<FixtureManifest.Acked>();
        try (var producer = new PageviewProducer(PageviewProducer.kafkaProducer(
                settings.require("kafka.bootstrap.servers"), props), settings.get("kafka.topic", PageviewContract.TOPIC))) {
            for (var d : plan.deliveries()) {
                advanceUntil(producer, d.sendAtMillis());
                acked.add(new FixtureManifest.Acked(d, producer.sendVisit(d.visit())));
            }
            advanceUntil(producer, plan.cutoffMillis() + 2_000);
            if (producer.sendProgress().timestamp() < plan.cutoffMillis()) {
                throw new IllegalStateException("Broker clock has not passed the fixture cutoff");
            }
        }
        var manifest = FixtureManifest.build(runId, seed, plan, acked);
        LOG.info("fixture deliveries={} timing_miss={} agg_key={}", acked.size(),
                manifest.get("timing_miss").asBoolean(), manifest.at("/expected/agg_key").asText());
        try (ObjectStore store = ObjectStoreSpec.fromSettings(settings).open()) {
            publish(store, runId, FixtureManifest.toBytes(manifest));
        }
    }

    // Keep broker time advancing while the Flink generator is stopped.
    private static void advanceUntil(PageviewProducer producer, long deadline) throws Exception {
        long remaining;
        while ((remaining = deadline - System.currentTimeMillis()) > 0) {
            Thread.sleep(Math.min(remaining, 1_000));
            if (remaining > 1_000) {
                producer.sendProgress();
            }
        }
    }

    static void publish(ObjectStore store, String runId, byte[] body) {
        String key = OutputLayout.FIXTURE_PREFIX + runId + ".json";
        if (!store.createIfAbsent(key, body, Map.of())) {
            throw new IllegalStateException("Fixture ledger already exists: " + key);
        }
        String latest = OutputLayout.FIXTURE_PREFIX + "latest.json";
        for (int i = 0; i < 5; i++) {
            var previous = store.head(latest);
            boolean updated = previous.isEmpty() ? store.createIfAbsent(latest, body, Map.of())
                    : store.replaceIfMatch(latest, body, Map.of(), previous.get().etag());
            if (updated) {
                LOG.info("fixture ledger stored at {} and {}", key, latest);
                return;
            }
        }
        throw new IllegalStateException("Could not update " + latest);
    }
}
