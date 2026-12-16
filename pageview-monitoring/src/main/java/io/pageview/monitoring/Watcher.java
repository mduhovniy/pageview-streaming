package io.pageview.monitoring;

import com.sun.net.httpserver.HttpServer;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import io.pageview.common.OutputLayout;
import io.pageview.common.store.ObjectStore;
import io.pageview.monitoring.snapshot.DashboardRoutes;
import io.pageview.monitoring.snapshot.SnapshotBuilder;
import io.pageview.monitoring.snapshot.SnapshotPublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/** Each refresh shares one DuckDB recount between the local Prometheus gauges and the dashboard. */
public final class Watcher {

    private static final Logger LOG = LoggerFactory.getLogger(Watcher.class);

    private final ObjectStore store;
    private final Duration interval;
    private final int lookbackMinutes;
    private final PrometheusMeterRegistry registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
    private final AtomicLong lastCheckedMinute = new AtomicLong();
    private final AtomicLong lastRows = new AtomicLong();
    private final AtomicLong lastGap = new AtomicLong();
    private final AtomicLong lastRunSeconds = new AtomicLong();
    private final Counter checks;
    private final Counter negativeGaps;
    private final Counter errors;
    private final Counter snapshotErrors;
    private SnapshotBuilder snapshots;

    public Watcher(ObjectStore store, Duration interval, int lookbackMinutes) {
        this.store = store;
        this.interval = interval;
        this.lookbackMinutes = lookbackMinutes;
        Gauge.builder("watch.last.checked.minute.seconds", lastCheckedMinute, AtomicLong::get).register(registry);
        Gauge.builder("watch.last.minute.rows", lastRows, AtomicLong::get).register(registry);
        Gauge.builder("watch.last.minute.raw.minus.live", lastGap, AtomicLong::get)
                .description("Late or invalid visits explain a positive gap; a negative gap is an error").register(registry);
        Gauge.builder("watch.last.run.timestamp.seconds", lastRunSeconds, AtomicLong::get).register(registry);
        checks = Counter.builder("watch.minutes.checked").register(registry);
        negativeGaps = Counter.builder("watch.negative.gaps").register(registry);
        errors = Counter.builder("watch.errors").register(registry);
        snapshotErrors = Counter.builder("watch.snapshot.errors").register(registry);
    }

    public Watcher withSnapshots(SnapshotBuilder builder) {
        this.snapshots = builder;
        return this;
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
        long now = System.currentTimeMillis();
        int history = lookbackMinutes + 1; // Metrics allow an extra minute for the raw refresh.
        if (snapshots != null) {
            history = Math.max(history, snapshots.lookbackMinutes());
        }
        List<DuckChecks.Minute> minutes;
        try (var duck = new DuckChecks()) {
            minutes = duck.read(store, now, history);
        } catch (Exception e) {
            if (snapshots != null) {
                snapshotErrors.increment();
            }
            throw e;
        }
        updateMetrics(minutes, now);
        if (snapshots != null) {
            try {
                SnapshotPublisher.publish(store, snapshots.build(now, minutes));
            } catch (Exception e) {
                snapshotErrors.increment();
                LOG.warn("snapshot failed: {}", e.toString());
            }
        }
    }

    private void updateMetrics(List<DuckChecks.Minute> minutes, long now) {
        long until = OutputLayout.minuteStart(now) - OutputLayout.MINUTE_MS;
        long from = until - lookbackMinutes * OutputLayout.MINUTE_MS;
        for (var minute : minutes) {
            if (!minute.published() || minute.start() < from || minute.start() >= until) {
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
        lastRunSeconds.set(Instant.now().getEpochSecond());
    }
}
