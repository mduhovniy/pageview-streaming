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
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Optional live checker. Every interval it recounts recently closed minutes from raw with DuckDB and exposes
 * a few gauges. The main dashboards do not depend on it. Closed minute files are cached; raw hour snapshots are
 * re-fetched each round in a single GET.
 *
 * <p>With a {@link SnapshotBuilder} it also publishes {@code monitor/latest.json} each round and serves the read-only
 * dashboard ({@code GET /} and {@code GET /snapshot} only) on its own listener. Compose publishes that listener on
 * the host loopback interface only.
 */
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
    private final Map<String, byte[]> closedMinuteCache = new LinkedHashMap<>(64, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, byte[]> e) {
            return size() > 120;
        }
    };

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
            publishSnapshot();
            Thread.sleep(interval.toMillis());
        }
    }

    void round() throws Exception {
        long now = System.currentTimeMillis();
        Path tmp = Files.createTempDirectory("watch");
        Map<String, Path> rawFiles = new LinkedHashMap<>();
        try (DuckChecks duck = new DuckChecks()) {
            // The aggregate can arrive before the next 15 s raw refresh. Allow one full minute to settle.
            for (int i = lookbackMinutes + 1; i >= 2; i--) {
                long minute = OutputLayout.minuteStart(now) - i * OutputLayout.MINUTE_MS;
                String aggKey = OutputLayout.aggMinuteKey(minute);
                byte[] agg = closedMinuteCache.get(aggKey);
                if (agg == null) {
                    agg = store.get(aggKey).map(ObjectStore.StoredObject::body).orElse(null);
                    if (agg == null) {
                        continue;
                    }
                    closedMinuteCache.put(aggKey, agg);
                }
                // Visits of this minute may have arrived in this hour or the next.
                List<Path> raws = new ArrayList<>();
                for (long h : new long[]{OutputLayout.hourStart(minute), OutputLayout.hourStart(minute + OutputLayout.HOUR_MS)}) {
                    String rawKey = OutputLayout.rawHourKey(h);
                    Path p = rawFiles.computeIfAbsent(rawKey, k -> store.get(k)
                            .map(o -> write(tmp, k, o.body())).orElse(null));
                    if (p != null) {
                        raws.add(p);
                    }
                }
                Path aggPath = DuckChecks.download(agg, tmp, aggKey);
                long gap = 0;
                for (DuckChecks.Row r : duck.compareMinute(raws, aggPath, minute / 1000, null)) {
                    gap += r.gap();
                    if (r.gap() < 0) {
                        negativeGaps.increment();
                        LOG.warn("minute {} postcode has more live than raw views", aggKey);
                    }
                }
                checks.increment();
                lastCheckedMinute.set(minute / 1000);
                lastRows.set(duck.aggRowCount(aggPath));
                lastGap.set(gap);
            }
        } finally {
            // Each round downloads fresh snapshots into its own flat directory, also on a failed query.
            try (var files = Files.newDirectoryStream(tmp)) {
                for (Path file : files) {
                    Files.deleteIfExists(file);
                }
            }
            Files.deleteIfExists(tmp);
        }
        lastRunSeconds.set(Instant.now().getEpochSecond());
    }

    void publishSnapshot() {
        if (snapshots == null) {
            return;
        }
        try {
            SnapshotPublisher.Outcome o = SnapshotPublisher.publish(store, snapshots.build());
            LOG.debug("snapshot {}", o);
        } catch (Exception e) {
            // The previous good snapshot stays visible and ages; the page shows it as stale.
            snapshotErrors.increment();
            LOG.warn("snapshot failed: {}", e.toString());
        }
    }

    private static Path write(Path dir, String key, byte[] body) {
        try {
            return DuckChecks.download(body, dir, key);
        } catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
    }
}
