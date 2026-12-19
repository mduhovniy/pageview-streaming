package io.pageview.monitoring;

import com.sun.net.httpserver.HttpServer;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import io.pageview.common.OutputLayout;
import io.pageview.monitoring.snapshot.DashboardRoutes;
import io.pageview.monitoring.snapshot.SnapshotBuilder;
import io.pageview.monitoring.snapshot.SnapshotPublisher;
import io.pageview.monitoring.store.ObjectStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/** Each refresh shares one cached recount between the local Prometheus gauges and the dashboard snapshot. */
public final class Watcher {

    private static final Logger LOG = LoggerFactory.getLogger(Watcher.class);

    private final ObjectStore store;
    private final SnapshotBuilder snapshots;
    private final DuckChecks.Budget budget;
    private final Duration interval;
    private final PrometheusMeterRegistry registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
    private final AtomicLong lastCheckedMinute = new AtomicLong();
    private final AtomicLong lastRows = new AtomicLong();
    private final AtomicLong lastGap = new AtomicLong();
    private final AtomicLong lastRunSeconds = new AtomicLong();
    private final AtomicLong bytesFetched = new AtomicLong();
    private final AtomicLong partsFetched = new AtomicLong();
    private final AtomicLong durationMillis = new AtomicLong();
    private final AtomicLong catchingUp = new AtomicLong();
    private final AtomicLong conflicts = new AtomicLong();
    private final AtomicLong newestRawPartMillis = new AtomicLong();
    private final Counter checks;
    private final Counter negativeGaps;
    private final Counter errors;

    public Watcher(ObjectStore store, SnapshotBuilder snapshots, DuckChecks.Budget budget, Duration interval) {
        this.store = store;
        this.snapshots = snapshots;
        this.budget = budget;
        this.interval = interval;
        Gauge.builder("watch.last.checked.minute.seconds", lastCheckedMinute, AtomicLong::get).register(registry);
        Gauge.builder("watch.last.minute.rows", lastRows, AtomicLong::get).register(registry);
        Gauge.builder("watch.last.minute.raw.minus.live", lastGap, AtomicLong::get)
                .description("Late or invalid visits explain a positive gap; a negative gap is an error").register(registry);
        Gauge.builder("watch.last.run.timestamp.seconds", lastRunSeconds, AtomicLong::get).register(registry);
        Gauge.builder("watch.last.run.bytes.fetched", bytesFetched, AtomicLong::get).register(registry);
        Gauge.builder("watch.last.run.parts.fetched", partsFetched, AtomicLong::get).register(registry);
        Gauge.builder("watch.last.run.duration.ms", durationMillis, AtomicLong::get).register(registry);
        Gauge.builder("watch.catching.up", catchingUp, AtomicLong::get)
                .description("1 while a cold cache is rebuilt across refreshes").register(registry);
        Gauge.builder("watch.conflict.minutes", conflicts, AtomicLong::get)
                .description("Minutes with more than one complete aggregate part").register(registry);
        Gauge.builder("watch.newest.raw.part.age.seconds", newestRawPartMillis,
                        v -> v.get() == 0 ? Double.NaN : (System.currentTimeMillis() - v.get()) / 1000.0)
                .description("Unknown until the first part exists; the raw job's uncommitted age covers that case")
                .register(registry);
        Gauge.builder("watch.snapshot.age.seconds", store, s -> {
            Long age = Refresh.snapshotAgeSeconds(s);
            return age == null ? Double.NaN : age;
        }).register(registry);
        checks = Counter.builder("watch.minutes.checked").register(registry);
        negativeGaps = Counter.builder("watch.negative.gaps").register(registry);
        errors = Counter.builder("watch.errors").register(registry);
    }

    /** The Prometheus text exposition, as served on {@code /metrics}. */
    String scrape() {
        return registry.scrape();
    }

    /** Serves the dashboard routes. Every request maps to a fixed response; nothing from it reaches storage. */
    public HttpServer serveDashboard(String bind, int port) throws java.io.IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress(bind, port), 0);
        server.createContext("/", ex -> {
            try (ex) {
                DashboardRoutes.Response r = DashboardRoutes.handle(ex.getRequestMethod(), ex.getRequestURI().getRawPath(),
                        ex.getRequestURI().getRawQuery(),
                        () -> store.get(SnapshotPublisher.KEY).map(ObjectStore.StoredObject::body));
                r.headers().forEach((k, v) -> ex.getResponseHeaders().set(k, v));
                ex.getResponseHeaders().set("Content-Type", r.contentType());
                boolean head = "HEAD".equals(ex.getRequestMethod());
                ex.sendResponseHeaders(r.status(), head || r.body().length == 0 ? -1 : r.body().length);
                if (!head && r.body().length > 0) {
                    ex.getResponseBody().write(r.body());
                }
            }
        });
        server.start();
        LOG.info("dashboard on {}:{}", bind, port);
        return server;
    }

    public void run(int port) throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress(port), 0);
        server.createContext("/metrics", ex -> {
            byte[] b = registry.scrape().getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().add("Content-Type", "text/plain; version=0.0.4");
            ex.sendResponseHeaders(200, b.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(b);
            }
        });
        server.start();
        LOG.info("watching every {}s, metrics on :{}/metrics", interval.toSeconds(), port);
        while (!Thread.currentThread().isInterrupted()) {
            try {
                round();
            } catch (Exception e) {
                errors.increment();
                LOG.warn("watch round failed: {}", e.toString());
            }
            Thread.sleep(interval.toMillis());
        }
    }

    private void round() throws Exception {
        var outcome = Refresh.run(store, snapshots, budget);
        var result = outcome.result();
        bytesFetched.set(result.bytesFetched());
        partsFetched.set(result.partsFetched());
        durationMillis.set(outcome.durationMillis());
        catchingUp.set(result.complete() ? 0 : 1);
        newestRawPartMillis.set(result.newestRawPart());
        conflicts.set(result.minutes().stream().filter(DuckChecks.Minute::conflict).count());
        lastRunSeconds.set(Instant.now().getEpochSecond());
        if (result.complete()) {
            updateMetrics(result.minutes(), snapshots.now());
        }
    }

    /**
     * Gap metrics for unambiguous published minutes only. A minute with two results has no known live count, so it
     * neither counts a negative gap nor replaces the last checked minute; {@code watch_conflict_minutes} reports it.
     */
    void updateMetrics(List<DuckChecks.Minute> minutes, long now) {
        // Skip the newest closed minute: its raw part may not be committed yet.
        long until = OutputLayout.minuteStart(now) - OutputLayout.MINUTE_MS;
        for (var minute : minutes) {
            if (!minute.published() || minute.conflict() || minute.start() >= until) {
                continue;
            }
            long deficits = minute.rows().stream().filter(row -> row.gap() < 0).count();
            if (deficits > 0) {
                negativeGaps.increment(deficits);
                LOG.warn("{} postcodes have more live than raw views in {}", deficits, OutputLayout.isoSeconds(minute.start()));
            }
            checks.increment();
            lastCheckedMinute.set(minute.start() / 1000);
            lastRows.set(minute.rows().stream().filter(row -> row.liveViews() > 0).count());
            lastGap.set(minute.rawViews() - minute.liveViews());
        }
    }
}
