package io.pageview.monitoring.snapshot;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.pageview.common.OutputLayout;
import io.pageview.common.store.ObjectStore;
import io.pageview.monitoring.DuckChecks;

import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Build the public dashboard from aggregate counts and job health. Unknown measurements stay null. */
public final class SnapshotBuilder {

    public static final int SCHEMA = 1;
    private static final ObjectMapper MAPPER = new ObjectMapper();

    public record Options(int lookbackMinutes, Duration grace, Duration publishAllowance, Duration settle,
                          Duration staleAfter, int topDistricts) {
        public static Options forPipeline(int lookback, int grace, int delay, int publishAllowance) {
            if (grace < 0 || grace > 3600 || delay < 1 || delay > 30 || lookback < 1) {
                throw new IllegalArgumentException("monitor window outside supported limits");
            }
            int minutes = Math.max(lookback, Math.max((grace + 59) / 60, delay) + 5);
            return new Options(minutes, Duration.ofSeconds(grace), Duration.ofSeconds(publishAllowance),
                    Duration.ofMinutes(delay + 1L), Duration.ofMinutes(3).plusSeconds(grace), 10);
        }

        public static Options defaults() {
            return new Options(10, Duration.ofSeconds(5), Duration.ofSeconds(30), Duration.ofMinutes(3),
                    Duration.ofMinutes(3), 10);
        }
    }

    private final ObjectStore store;
    private final Sources.HealthSource health;
    private final Sources.CounterSource counters;
    private final Clock clock;
    private final Options options;

    public SnapshotBuilder(ObjectStore store, Sources.HealthSource health, Sources.CounterSource counters, Clock clock,
                           Options options) {
        this.store = store;
        this.health = health;
        this.counters = counters;
        this.clock = clock;
        this.options = options;
    }

    public int lookbackMinutes() {
        return options.lookbackMinutes();
    }

    public ObjectNode build() throws Exception {
        long now = clock.millis();
        List<DuckChecks.Minute> minutes;
        try (var duck = new DuckChecks()) {
            minutes = duck.read(store, now, lookbackMinutes());
        } catch (Exception unavailable) {
            ObjectNode root = header(now, safeJobs(), safeCounters());
            root.put("status", "unknown").put("reason", "storage unavailable");
            root.putNull("latest_minute").putNull("totals");
            root.putArray("series");
            root.putArray("top_districts");
            return root;
        }
        return build(now, minutes);
    }

    /** Locally the watcher shares one recount between the Prometheus gauges and this dashboard. */
    public ObjectNode build(long now, List<DuckChecks.Minute> minutes) throws Exception {
        var jobs = safeJobs();
        var counters = safeCounters();
        var root = header(now, jobs, counters);
        long probe = probeMinute(counters.probeMinuteSeconds());
        long from = OutputLayout.minuteStart(now) - lookbackMinutes() * OutputLayout.MINUTE_MS;
        var traffic = minutes.stream().filter(m -> m.start() >= from && m.start() != probe).toList();
        for (var minute : minutes) {
            if (minute.start() == probe && probe >= from) {
                var check = root.putObject("probe");
                check.put("minute", OutputLayout.isoSeconds(probe)).put("raw", minute.rawViews());
                check.put("live", minute.published() ? minute.liveViews() : null);
            }
        }
        addTraffic(root, traffic, jobs, now);
        return root;
    }

    private ObjectNode header(long now, List<Sources.JobHealth> jobs, Sources.Counters counters) {
        ObjectNode root = MAPPER.createObjectNode();
        root.put("schema", SCHEMA).put("generated_at", OutputLayout.isoSeconds(now));
        root.put("lookback_minutes", lookbackMinutes());
        ArrayNode jobArray = root.putArray("jobs");
        for (String name : Sources.JOBS) {
            var job = jobs.stream().filter(j -> j.job().equals(name)).findFirst();
            jobArray.addObject().put("job", name)
                    .put("state", job.map(Sources.JobHealth::state).orElse("UNKNOWN"))
                    .put("sampled_at", job.map(Sources.JobHealth::sampledAt).map(SnapshotBuilder::iso).orElse(null));
        }
        root.putObject("counters")
                .put("duplicates", counters.duplicates()).put("late", counters.late()).put("invalid", counters.invalid())
                .put("lag", counters.lag()).put("lag_unit", counters.lagUnit()).put("sampled_at", iso(counters.sampledAt()));
        return root;
    }

    private long probeMinute(Long seconds) throws Exception {
        if (seconds != null && seconds > 0) {
            return seconds * 1000;
        }
        // The gauge disappears if the generator stops. Keep excluding its startup traffic.
        return SnapshotPublisher.read(store).map(s -> s.at("/probe/minute").asText(null))
                .map(s -> Instant.parse(s).toEpochMilli()).orElse(-1L);
    }

    private void addTraffic(ObjectNode root, List<DuckChecks.Minute> minutes, List<Sources.JobHealth> jobs, long now) {
        ArrayNode series = root.putArray("series");
        Map<String, Long> rankings = new HashMap<>();
        long rawTotal = 0;
        long liveTotal = 0;
        long gap = 0;
        int published = 0;
        int missing = 0;
        boolean provisional = false;
        DuckChecks.Minute latest = null;
        DuckChecks.Minute firstRaw = null;

        for (var minute : minutes) {
            long raw = minute.rawViews();
            rawTotal += raw;
            if (raw > 0 && firstRaw == null) {
                firstRaw = minute;
            }
            long cutoff = minute.start() + OutputLayout.MINUTE_MS + options.grace().toMillis();
            var point = series.addObject().put("minute", OutputLayout.isoSeconds(minute.start())).put("raw", raw);
            if (!minute.published()) {
                if (now < cutoff + options.publishAllowance().toMillis()) {
                    point.put("state", "open");
                } else if (raw > 0) {
                    point.put("state", "missing");
                    missing++;
                } else {
                    point.put("state", "empty");
                }
                point.putNull("live").putNull("gap").put("provisional", false);
                continue;
            }

            long live = minute.liveViews();
            boolean settling = now < cutoff + options.settle().toMillis();
            point.put("state", "published").put("live", live).put("gap", raw - live).put("provisional", settling);
            latest = minute;
            published++;
            liveTotal += live;
            gap += raw - live;
            provisional |= settling;
            for (var row : minute.rows()) {
                if (row.liveViews() > 0) {
                    rankings.merge(row.postcode(), row.liveViews(), Long::sum);
                }
            }
        }

        root.putObject("totals").put("raw", rawTotal).put("live", liveTotal).put("gap_published_minutes", gap)
                .put("published_minutes", published).put("missing_minutes", missing).put("provisional", provisional);
        addLatest(root, latest, now);
        addRankings(root, rankings, liveTotal);
        root.put("status", status(jobs, latest == null ? firstRaw : latest, missing, now));
    }

    private static void addLatest(ObjectNode root, DuckChecks.Minute latest, long now) {
        if (latest == null) {
            root.putNull("latest_minute");
            return;
        }
        long live = latest.liveViews();
        long raw = latest.rawViews();
        root.putObject("latest_minute").put("minute", OutputLayout.isoSeconds(latest.start()))
                .put("live", live).put("raw", raw).put("gap", raw - live)
                .put("visits_per_second", Math.round(live / 60.0 * 100) / 100.0)
                .put("age_seconds", (now - latest.start() - OutputLayout.MINUTE_MS) / 1000);
    }

    private void addRankings(ObjectNode root, Map<String, Long> counts, long total) {
        ArrayNode top = root.putArray("top_districts");
        var byViews = Map.Entry.<String, Long>comparingByValue(Comparator.reverseOrder());
        var ranked = counts.entrySet().stream().sorted(byViews.thenComparing(Map.Entry::getKey))
                .limit(options.topDistricts()).toList();
        for (var row : ranked) {
            top.addObject().put("postcode", row.getKey()).put("pageviews", row.getValue());
        }
        if (ranked.isEmpty()) {
            root.putNull("leader");
            return;
        }
        var leader = ranked.get(0);
        root.putObject("leader").put("postcode", leader.getKey()).put("pageviews", leader.getValue())
                .put("share", Math.round(leader.getValue() * 1000.0 / total) / 1000.0);
    }

    private String status(List<Sources.JobHealth> jobs, DuckChecks.Minute reference, int missing, long now) {
        boolean stopped = !jobs.isEmpty() && Sources.JOBS.stream().anyMatch(name ->
                jobs.stream().noneMatch(job -> job.job().equals(name) && job.running()));
        if (reference == null) {
            return stopped ? "degraded" : "idle";
        }
        if (now - reference.start() - OutputLayout.MINUTE_MS > options.staleAfter().toMillis()) {
            return "stale";
        }
        return stopped || missing > 0 ? "degraded" : "ok";
    }

    private List<Sources.JobHealth> safeJobs() {
        try {
            return health == null ? List.of() : health.jobs();
        } catch (Exception e) {
            return List.of();
        }
    }

    private Sources.Counters safeCounters() {
        try {
            return counters == null ? Sources.Counters.unknown() : counters.counters();
        } catch (Exception e) {
            return Sources.Counters.unknown();
        }
    }

    private static String iso(Instant time) {
        return time == null ? null : OutputLayout.isoSeconds(time.toEpochMilli());
    }

    public static byte[] toBytes(ObjectNode snapshot) throws IOException {
        return MAPPER.writeValueAsBytes(snapshot);
    }
}
