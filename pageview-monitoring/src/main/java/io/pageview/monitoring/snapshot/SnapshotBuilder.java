package io.pageview.monitoring.snapshot;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.pageview.common.OutputLayout;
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
        /**
         * Raw counts stay provisional through the delivery delay, one raw checkpoint ({@code rawPublishSeconds})
         * and one refresh. A minute is stale three minutes after its cutoff.
         */
        public static Options forPipeline(int lookback, int grace, int delay, int publishAllowance, int rawPublishSeconds) {
            if (grace < 0 || grace > 3600 || delay < 1 || delay > 30 || lookback < 1 || rawPublishSeconds < 1) {
                throw new IllegalArgumentException("monitor window outside supported limits");
            }
            int minutes = Math.max(lookback, Math.max((grace + 59) / 60, delay) + 5);
            return new Options(minutes, Duration.ofSeconds(grace), Duration.ofSeconds(publishAllowance),
                    Duration.ofMinutes(delay + 1L).plusSeconds(rawPublishSeconds), Duration.ofMinutes(3).plusSeconds(grace), 10);
        }

        public static Options defaults() {
            return forPipeline(10, 5, 2, 30, 60);
        }
    }

    private final Sources.HealthSource health;
    private final Sources.CounterSource counters;
    private final Clock clock;
    private final Options options;

    public SnapshotBuilder(Sources.HealthSource health, Sources.CounterSource counters, Clock clock, Options options) {
        this.health = health;
        this.counters = counters;
        this.clock = clock;
        this.options = options;
    }

    public int lookbackMinutes() {
        return options.lookbackMinutes();
    }

    public long now() {
        return clock.millis();
    }

    /** Builds the dashboard from one complete recount of the lookback. */
    public ObjectNode build(long now, List<DuckChecks.Minute> minutes) {
        var jobs = safeJobs();
        var root = header(now, jobs, safeCounters());
        long from = OutputLayout.minuteStart(now) - lookbackMinutes() * OutputLayout.MINUTE_MS;
        addTraffic(root, minutes.stream().filter(m -> m.start() >= from).toList(), jobs, now);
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
                .put("estimated", counters.estimated())
                .put("lag", counters.lag()).put("lag_unit", counters.lagUnit()).put("sampled_at", iso(counters.sampledAt()));
        return root;
    }

    private void addTraffic(ObjectNode root, List<DuckChecks.Minute> minutes, List<Sources.JobHealth> jobs, long now) {
        ArrayNode series = root.putArray("series");
        Map<String, Long> rankings = new HashMap<>();
        long rawTotal = 0;
        long liveTotal = 0;
        long gap = 0;
        long settledRaw = 0;
        long settledLive = 0;
        int settled = 0;
        int published = 0;
        int missing = 0;
        int conflicts = 0;
        long staleBefore = now - options.staleAfter().toMillis() - OutputLayout.MINUTE_MS;
        long newest = minutes.stream().filter(m -> m.rawViews() > 0 || m.published())
                .mapToLong(DuckChecks.Minute::start).max().orElse(-1);
        boolean quiet = newest < staleBefore;
        boolean generatorStopped = jobs.stream().anyMatch(job -> job.job().equals("generator")
                && ("READY".equals(job.state()) || "FINISHED".equals(job.state()) || "CANCELED".equals(job.state())));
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
                // A quiet stream has no later event to advance the watermark past its last window.
                boolean waitingForTraffic = (quiet || generatorStopped) && raw > 0
                        && minute.start() + options.grace().toMillis() >= newest;
                if (waitingForTraffic) {
                    point.put("waiting_for_input", true);
                }
                if (waitingForTraffic || now < cutoff + options.publishAllowance().toMillis()) {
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

            boolean settling = now < cutoff + options.settle().toMillis();
            if (minute.conflict()) {
                // Two results for one minute: neither is known to be right. Keep raw visible, leave live and gap
                // unknown and keep the minute out of every published total.
                conflicts++;
                point.put("state", "conflict").putNull("live").putNull("gap").put("provisional", settling);
                continue;
            }
            long live = minute.liveViews();
            point.put("state", "published").put("live", live).put("provisional", settling)
                    .put("gap", settling ? null : raw - live);
            latest = minute;
            published++;
            liveTotal += live;
            gap += raw - live;
            if (!settling) {
                settled++;
                settledRaw += raw;
                settledLive += live;
            }
            for (var row : minute.rows()) {
                if (row.liveViews() > 0) {
                    rankings.merge(row.postcode(), row.liveViews(), Long::sum);
                }
            }
        }

        // Keep the observed totals for API clients. Compare only the same settled minutes on both sides.
        boolean provisional = settled < published;
        root.putObject("totals").put("raw", rawTotal).put("live", liveTotal).put("gap_published_minutes", gap)
                .put("published_minutes", published).put("missing_minutes", missing).put("conflict_minutes", conflicts)
                .put("provisional", provisional);
        if (settled == 0) {
            root.putNull("settled");
        } else {
            root.putObject("settled").put("minutes", settled).put("raw", settledRaw).put("live", settledLive)
                    .put("gap", settledRaw - settledLive);
        }
        addLatest(root, latest, now, provisional);
        addRankings(root, rankings, liveTotal);
        var reference = latest == null ? firstRaw : latest;
        boolean stalled = !quiet && reference != null && reference.start() < staleBefore;
        root.put("status", status(jobs, quiet, stalled, missing, conflicts));
    }

    private static void addLatest(ObjectNode root, DuckChecks.Minute latest, long now, boolean provisional) {
        if (latest == null) {
            root.putNull("latest_minute");
            return;
        }
        long live = latest.liveViews();
        long raw = latest.rawViews();
        root.putObject("latest_minute").put("minute", OutputLayout.isoSeconds(latest.start()))
                .put("live", live).put("raw", raw).put("provisional", provisional)
                .put("gap", provisional ? null : raw - live)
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

    private static String status(List<Sources.JobHealth> jobs, boolean quiet, boolean stalled, int missing, int conflicts) {
        boolean stopped = !jobs.isEmpty() && Sources.JOBS.stream().anyMatch(name ->
                jobs.stream().noneMatch(job -> job.job().equals(name) && job.running()));
        if (stopped || conflicts > 0) {
            return "degraded";
        }
        if (stalled) {
            return "stale";
        }
        return missing > 0 ? "degraded" : quiet ? "idle" : "ok";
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
