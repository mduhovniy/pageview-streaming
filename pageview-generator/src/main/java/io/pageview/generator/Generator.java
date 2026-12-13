package io.pageview.generator;

import io.pageview.common.OutputLayout;
import io.pageview.common.Settings;
import io.pageview.common.store.ObjectStore;
import io.pageview.common.store.ObjectStoreSpec;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Runs one generator session: {@code live} traffic at a configured rate, or the bounded {@code fixture}.
 *
 * <p>All sends happen on one scheduler thread. A progress record is sent once per second whenever no business
 * record went out in the last second (always while paused), so both jobs' broker-time clocks keep moving. A
 * bounded run keeps sending progress until the cutoff of the last minute it touched has passed, then optionally
 * idles with the heartbeat on.
 */
public final class Generator {

    private static final Logger LOG = LoggerFactory.getLogger(Generator.class);

    public enum Mode { LIVE, FIXTURE }

    private final Settings settings;
    private final GeneratorMetrics metrics;
    private final PageviewProducer producer;
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "generator-sender");
        t.setDaemon(true);
        return t;
    });

    private final AtomicBoolean paused = new AtomicBoolean();
    private final Set<CompletableFuture<RecordMetadata>> inflight = ConcurrentHashMap.newKeySet();
    private final AtomicLong maxEventMillis = new AtomicLong(Long.MIN_VALUE);
    private final Mode mode;
    private final long seed;
    private final long graceMillis;
    private final String runId;
    private volatile String phase = "starting";

    public Generator(Settings settings, GeneratorMetrics metrics, PageviewProducer producer) {
        this.settings = settings;
        this.metrics = metrics;
        this.producer = producer;
        this.mode = Mode.valueOf(settings.get("mode", "live").toUpperCase());
        this.seed = settings.getLong("seed", System.nanoTime());
        this.graceMillis = settings.getSeconds("grace.seconds", 5).toMillis();
        this.runId = settings.get("run.id", mode.name().toLowerCase() + "-" + Instant.now().toString()
                .replace(":", "").replace(".", "").replace("-", ""));
        paused.set(settings.getBoolean("start.paused", false));
        metrics.paused.set(paused.get() ? 1 : 0);
    }

    public void pause() {
        paused.set(true);
        metrics.paused.set(1);
        LOG.info("paused");
    }

    public void resume() {
        paused.set(false);
        metrics.paused.set(0);
        LOG.info("resumed");
    }

    public String status() {
        return "{\"run_id\":\"" + runId + "\",\"mode\":\"" + mode + "\",\"phase\":\"" + phase
                + "\",\"paused\":" + paused.get() + ",\"seed\":" + seed + "}\n";
    }

    /** Runs the session to completion. Returns when the bounded part is finished. */
    public void run() throws Exception {
        LOG.info("run_id={} mode={} seed={} grace_seconds={} rate_per_sec={} duration_seconds={} late_percent={} "
                        + "delay_seconds={} duplicate_percent={}",
                runId, mode, seed, graceMillis / 1000.0, settings.get("rate.per.sec", "1"),
                settings.get("duration.seconds", "0"), settings.get("late.percent", "0"),
                settings.get("delay.seconds", "10"), settings.get("duplicate.percent", "0"));
        ScheduledFuture<?> heartbeat = scheduler.scheduleAtFixedRate(this::heartbeat, 1000, 1000, TimeUnit.MILLISECONDS);
        try {
            if (mode == Mode.FIXTURE) {
                runFixtureBesidePeer();
            } else {
                runLive();
            }
            metrics.completed.set(1);
            phase = "completed";
            LOG.info("run_id={} completed", runId);
        } finally {
            if (!settings.getBoolean("heartbeat.when.idle", true) || !settings.getBoolean("idle.after.completion", false)) {
                heartbeat.cancel(false);
            }
        }
    }

    private void heartbeat() {
        long now = System.currentTimeMillis();
        if (paused.get() || now - producer.lastBusinessSendMillis() >= 1000) {
            producer.sendProgress();
        }
    }

    // ---------------------------------------------------------------- live

    private void runLive() throws Exception {
        double rate = settings.getDouble("rate.per.sec", 1.0);
        long durationSec = settings.getLong("duration.seconds", 0);
        double latePercent = settings.getDouble("late.percent", 0);
        double dupPercent = settings.getDouble("duplicate.percent", 0);
        Duration delay = settings.getSeconds("delay.seconds", 10);
        metrics.requestedRatePerSecMilli.set(Math.round(rate * 1000));
        VisitFactory factory = new VisitFactory(seed);

        long periodMicros = Math.max(1, Math.round(1_000_000.0 / rate));
        phase = "running";
        ScheduledFuture<?> tick = scheduler.scheduleAtFixedRate(() -> {
            if (paused.get()) {
                return;
            }
            long now = System.currentTimeMillis();
            Visit v = factory.next(now / 1000L);
            metrics.uniqueVisits.increment();
            maxEventMillis.accumulateAndGet(v.timestampSeconds() * 1000L, Math::max);
            if (factory.chance(latePercent)) {
                metrics.delaysInjected.increment();
                schedule(v, delay.toMillis());
            } else {
                track(producer.sendVisit(v));
            }
            if (factory.chance(dupPercent)) {
                metrics.duplicatesInjected.increment();
                schedule(v, 200 + (long) (factory.nextDouble() * 1800));
            }
        }, 0, periodMicros, TimeUnit.MICROSECONDS);

        if (durationSec <= 0) {
            LOG.info("live mode without DURATION_SECONDS: running until stopped");
            tick.get();
            return;
        }
        Thread.sleep(durationSec * 1000L);
        tick.cancel(false);
        // Finish any tick already running before taking a snapshot of outstanding sends.
        scheduler.submit(() -> {}).get();
        phase = "draining";
        waitForPending();
        advancePastCutoff(maxEventMillis.get());
    }

    // Live mode runs indefinitely. Only outstanding sends need to be retained for a bounded run's drain.
    private void track(CompletableFuture<RecordMetadata> send) {
        inflight.add(send);
        metrics.pending.incrementAndGet();
        send.whenComplete((md, ex) -> {
            inflight.remove(send);
            metrics.pending.decrementAndGet();
        });
    }

    private void schedule(Visit v, long delayMillis) {
        CompletableFuture<RecordMetadata> f = new CompletableFuture<>();
        track(f);
        scheduler.schedule(() -> {
            producer.sendVisit(v).whenComplete((md, ex) -> {
                if (ex != null) {
                    f.completeExceptionally(ex);
                } else {
                    f.complete(md);
                }
            });
        }, delayMillis, TimeUnit.MILLISECONDS);
    }

    private void waitForPending() throws InterruptedException {
        for (CompletableFuture<RecordMetadata> f : List.copyOf(inflight)) {
            try {
                f.get();
            } catch (ExecutionException e) {
                // Counted by the send callback; keep draining.
            }
        }
        producer.flush();
    }

    /** Keep stream time moving until the last touched minute's cutoff has passed, so it gets published. */
    private void advancePastCutoff(long lastEventMillis) throws InterruptedException {
        if (lastEventMillis == Long.MIN_VALUE) {
            return;
        }
        long target = OutputLayout.minuteStart(lastEventMillis) + 60_000L + graceMillis + 2_000L;
        phase = "advancing-clock";
        while (System.currentTimeMillis() < target || metrics.lastAckBrokerMillis.get() < target) {
            Thread.sleep(250);
        }
        producer.sendProgress().join();
    }

    // ---------------------------------------------------------------- fixture

    /**
     * With {@code PAUSE_PEER_URL} (e.g. {@code http://generator:9400}), the long-running live generator is paused
     * for the fixture and resumed afterwards, and the fixture uses the next whole minute. That minute then holds
     * fixture visits only, so the expected outputs stay exact. The paused peer keeps sending progress records.
     */
    private void runFixtureBesidePeer() throws Exception {
        String peer = settings.get("pause.peer.url", "");
        if (peer.isBlank()) {
            runFixture(System.currentTimeMillis());
            return;
        }
        control(peer, "pause");
        try {
            long now = System.currentTimeMillis();
            runFixture(now - Math.floorMod(now, OutputLayout.MINUTE_MS) + OutputLayout.MINUTE_MS);
        } finally {
            control(peer, "resume");
        }
    }

    private static void control(String peer, String action) throws Exception {
        var client = java.net.http.HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
        var request = java.net.http.HttpRequest.newBuilder(java.net.URI.create(peer.replaceAll("/+$", "") + "/" + action))
                .timeout(Duration.ofSeconds(5)).POST(java.net.http.HttpRequest.BodyPublishers.noBody()).build();
        var response = client.send(request, java.net.http.HttpResponse.BodyHandlers.discarding());
        if (response.statusCode() / 100 != 2) {
            throw new IllegalStateException("peer " + action + " returned HTTP " + response.statusCode());
        }
        LOG.info("peer generator {}d at {}", action, peer);
    }

    private void runFixture(long notBeforeMillis) throws Exception {
        VisitFactory factory = new VisitFactory(seed);
        FixturePlan plan = FixturePlan.plan(notBeforeMillis, graceMillis, factory);
        LOG.info("fixture minute={} cutoff={} first_send={}", OutputLayout.isoSeconds(plan.minuteStartMillis()),
                OutputLayout.isoSeconds(plan.cutoffMillis()),
                OutputLayout.isoSeconds(plan.deliveries().get(0).sendAtMillis()));
        phase = "waiting-for-minute";

        List<CompletableFuture<FixtureManifest.Acked>> acks = new ArrayList<>();
        for (FixturePlan.Delivery d : plan.deliveries()) {
            CompletableFuture<FixtureManifest.Acked> f = new CompletableFuture<>();
            acks.add(f);
            long delay = Math.max(0, d.sendAtMillis() - System.currentTimeMillis());
            scheduler.schedule(() -> {
                phase = "sending";
                if (d.duplicate()) {
                    metrics.duplicatesInjected.increment();
                } else {
                    metrics.uniqueVisits.increment();
                }
                if (d.sendAtMillis() / 1000L > d.visit().timestampSeconds()) {
                    metrics.delaysInjected.increment();
                }
                producer.sendVisit(d.visit()).whenComplete((md, ex) -> {
                    if (ex != null) {
                        f.completeExceptionally(ex);
                    } else {
                        f.complete(new FixtureManifest.Acked(d, md));
                    }
                });
            }, delay, TimeUnit.MILLISECONDS);
        }
        List<FixtureManifest.Acked> acked = new ArrayList<>();
        for (CompletableFuture<FixtureManifest.Acked> f : acks) {
            acked.add(f.get(plan.lastSendMillis() - System.currentTimeMillis() + 60_000L, TimeUnit.MILLISECONDS));
        }
        advancePastCutoff(plan.minuteStartMillis());

        var manifest = FixtureManifest.build(runId, seed, plan, acked);
        LOG.info("fixture acknowledged deliveries={} timing_miss={} agg_key={}", acked.size(),
                manifest.get("timing_miss").asBoolean(), manifest.at("/expected/agg_key").asText());
        writeManifest(FixtureManifest.toBytes(manifest));
    }

    private void writeManifest(byte[] body) {
        if (settings.get("output.uri", null) == null) {
            LOG.info("OUTPUT_URI not set: fixture manifest not stored");
            return;
        }
        try (ObjectStore store = ObjectStoreSpec.fromSettings(settings).open()) {
            store.createIfAbsent(OutputLayout.FIXTURE_PREFIX + runId + ".json", body, Map.of());
            String latest = OutputLayout.FIXTURE_PREFIX + "latest.json";
            for (int i = 0; i < 5; i++) {
                Optional<ObjectStore.ObjectInfo> cur = store.head(latest);
                boolean ok = cur.isEmpty() ? store.createIfAbsent(latest, body, Map.of())
                        : store.replaceIfMatch(latest, body, Map.of(), cur.get().etag());
                if (ok) {
                    LOG.info("fixture manifest stored at {}{}.json and {}", OutputLayout.FIXTURE_PREFIX, runId, latest);
                    return;
                }
            }
            LOG.warn("could not update {}", latest);
        }
    }

    public void shutdown() {
        scheduler.shutdownNow();
    }
}
