package io.pageview.monitoring.snapshot;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.pageview.common.OutputLayout;
import io.pageview.common.store.ObjectStore;
import io.pageview.monitoring.DuckChecks;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Builds the sanitized dashboard snapshot shared by the laptop watcher and the AWS monitor function.
 *
 * <p>It reads the aggregate minute objects of the last {@code lookback} minutes and every raw arrival hour that can
 * hold their visits, then runs the documented DuckDB recount. The result has only synthetic aggregates: no payloads,
 * user or event ids, URLs, object keys, account details or console links. Every number that could not be read is
 * {@code null} and shown as unknown, never as zero.
 *
 * <p>Minute states: {@code published} (object exists), {@code open} (cutoff not yet passed plus allowance),
 * {@code missing} (raw has visits for it but no object appeared in time) and {@code empty} (no visits at all). A
 * published minute is {@code provisional} while delayed visits may still change its raw recount.
 */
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

    public ObjectNode build() throws Exception {
        long now = clock.millis();
        ObjectNode root = MAPPER.createObjectNode();
        root.put("schema", SCHEMA);
        root.put("generated_at", OutputLayout.isoSeconds(now));
        root.put("lookback_minutes", options.lookbackMinutes());

        List<Sources.JobHealth> jobs = safeJobs();
        ArrayNode jobArray = root.putArray("jobs");
        for (String name : Sources.JOBS) {
            ObjectNode j = jobArray.addObject().put("job", name);
            Optional<Sources.JobHealth> h = jobs.stream().filter(x -> x.job().equals(name)).findFirst();
            j.put("state", h.map(Sources.JobHealth::state).orElse("UNKNOWN"));
            putTime(j, "sampled_at", h.map(x -> x.sampledAt().toEpochMilli()).orElse(null));
        }

        Sources.Counters c = safeCounters();
        ObjectNode cn = root.putObject("counters");
        putLong(cn, "duplicates", c.duplicates());
        putLong(cn, "late", c.late());
        putLong(cn, "invalid", c.invalid());
        putLong(cn, "lag", c.lag());
        cn.put("lag_unit", c.lagUnit());
        putTime(cn, "sampled_at", c.sampledAt() == null ? null : c.sampledAt().toEpochMilli());

        long current = OutputLayout.minuteStart(now);
        long from = current - options.lookbackMinutes() * OutputLayout.MINUTE_MS;
        Path tmp = Files.createTempDirectory("snapshot");
        try {
            Inputs in;
            try {
                in = load(from, now, tmp);
            } catch (Exception e) {
                // An unavailable input must never be shown as zero visits.
                root.put("status", "unknown");
                root.put("reason", "storage unavailable");
                root.putNull("latest_minute");
                root.putArray("series");
                root.putArray("top_districts");
                root.putNull("totals");
                return root;
            }
            fill(root, in, from, current, now, jobs, c.probeMinuteSeconds());
        } finally {
            DuckChecks.deleteDownloads(tmp);
        }
        return root;
    }

    private record Inputs(Map<Long, Path> aggByMinute, List<Path> raw) {
    }

    private Inputs load(long from, long now, Path tmp) throws IOException {
        Map<Long, Path> agg = new LinkedHashMap<>();
        for (long m = from; m < OutputLayout.minuteStart(now); m += OutputLayout.MINUTE_MS) {
            String key = OutputLayout.aggMinuteKey(m);
            Optional<ObjectStore.StoredObject> o = store.get(key);
            if (o.isPresent()) {
                agg.put(m, DuckChecks.download(o.get().body(), tmp, key));
            }
        }
        List<Path> raw = new ArrayList<>();
        for (long h = OutputLayout.hourStart(from); h <= OutputLayout.hourStart(now); h += OutputLayout.HOUR_MS) {
            String key = OutputLayout.rawHourKey(h);
            Optional<ObjectStore.StoredObject> o = store.get(key);
            if (o.isPresent()) {
                raw.add(DuckChecks.download(o.get().body(), tmp, key));
            }
        }
        return new Inputs(agg, raw);
    }

    private void fill(ObjectNode root, Inputs in, long from, long current, long now, List<Sources.JobHealth> jobs, Long probeSeconds)
            throws Exception {
        Map<Long, DuckChecks.MinuteTotals> totals = new HashMap<>();
        // The gauge disappears when a generator is stopped. The last published minute still identifies the probe.
        long probe = probeSeconds != null && probeSeconds > 0 ? probeSeconds * 1000L :
                SnapshotPublisher.read(store).map(s -> s.at("/probe/minute").asText(null))
                        .map(s -> Instant.parse(s).toEpochMilli()).orElse(-1L);
        Map<Long, Path> liveOnly = new LinkedHashMap<>(in.aggByMinute());
        liveOnly.remove(probe);
        List<DuckChecks.Row> top;
        try (DuckChecks duck = new DuckChecks()) {
            for (DuckChecks.MinuteTotals t : duck.minuteTotals(in.raw(), in.aggByMinute().values(), from / 1000, current / 1000)) {
                totals.put(t.minuteStartSeconds() * 1000, t);
            }
            top = duck.topPostcodes(liveOnly.values(), options.topDistricts());
        }

        ArrayNode series = root.putArray("series");
        long rawSum = 0;
        long liveSum = 0;
        long rawOfPublished = 0;
        Long latestPublished = null;
        Long firstRawMinute = null;
        int missing = 0;
        boolean anyProvisional = false;
        for (long m = from; m < current; m += OutputLayout.MINUTE_MS) {
            DuckChecks.MinuteTotals t = totals.get(m);
            long raw = t == null ? 0 : t.rawViews();
            boolean published = in.aggByMinute().containsKey(m);
            if (m == probe) {
                ObjectNode check = root.putObject("probe").put("minute", OutputLayout.isoSeconds(m)).put("raw", raw);
                putLong(check, "live", published && t != null ? t.liveViews() : null);
                continue;
            }
            long cutoff = m + OutputLayout.MINUTE_MS + options.grace().toMillis();
            ObjectNode p = series.addObject();
            p.put("minute", OutputLayout.isoSeconds(m));
            p.put("raw", raw);
            if (firstRawMinute == null && raw > 0) {
                firstRawMinute = m;
            }
            rawSum += raw;
            if (published) {
                long live = t == null || t.liveViews() == null ? 0 : t.liveViews();
                boolean provisional = now < cutoff + options.settle().toMillis();
                anyProvisional |= provisional;
                p.put("state", "published");
                p.put("live", live);
                p.put("gap", raw - live);
                p.put("provisional", provisional);
                liveSum += live;
                rawOfPublished += raw;
                latestPublished = m;
            } else {
                String state = now < cutoff + options.publishAllowance().toMillis() ? "open" : raw > 0 ? "missing" : "empty";
                if (state.equals("missing")) {
                    missing++;
                }
                p.put("state", state);
                p.putNull("live");
                p.putNull("gap");
                p.put("provisional", false);
            }
        }

        if (latestPublished == null) {
            root.putNull("latest_minute");
        } else {
            ObjectNode latest = root.putObject("latest_minute");
            DuckChecks.MinuteTotals t = totals.get(latestPublished);
            long live = t == null || t.liveViews() == null ? 0 : t.liveViews();
            long raw = t == null ? 0 : t.rawViews();
            latest.put("minute", OutputLayout.isoSeconds(latestPublished));
            latest.put("live", live);
            latest.put("raw", raw);
            latest.put("gap", raw - live);
            latest.put("visits_per_second", Math.round(live / 60.0 * 100) / 100.0);
            latest.put("age_seconds", (now - (latestPublished + OutputLayout.MINUTE_MS)) / 1000);
        }
        ObjectNode tot = root.putObject("totals");
        tot.put("raw", rawSum);
        tot.put("live", liveSum);
        tot.put("gap_published_minutes", rawOfPublished - liveSum);
        tot.put("published_minutes", liveOnly.size());
        tot.put("missing_minutes", missing);
        tot.put("provisional", anyProvisional);

        ArrayNode topArray = root.putArray("top_districts");
        for (DuckChecks.Row r : top) {
            topArray.addObject().put("postcode", r.postcode()).put("pageviews", r.liveViews());
        }
        if (top.isEmpty()) {
            root.putNull("leader");
        } else {
            root.putObject("leader").put("postcode", top.get(0).postcode()).put("pageviews", top.get(0).liveViews())
                    .put("share", liveSum == 0 ? 0 : Math.round(top.get(0).liveViews() * 1000.0 / liveSum) / 1000.0);
        }

        boolean jobsKnown = !jobs.isEmpty();
        boolean allRunning = jobsKnown && Sources.JOBS.stream().allMatch(name ->
                jobs.stream().anyMatch(j -> j.job().equals(name) && j.running()));
        Long reference = latestPublished == null ? firstRawMinute : latestPublished;
        boolean stale = reference != null
                && now - (reference + OutputLayout.MINUTE_MS) > options.staleAfter().toMillis();
        String status;
        if (rawSum == 0 && latestPublished == null) {
            status = allRunning || !jobsKnown ? "idle" : "degraded";
        } else if (stale) {
            status = "stale";
        } else if (missing > 0 || (jobsKnown && !allRunning)) {
            status = "degraded";
        } else {
            status = "ok";
        }
        root.put("status", status);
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

    private static void putLong(ObjectNode n, String field, Long v) {
        if (v == null) {
            n.putNull(field);
        } else {
            n.put(field, v);
        }
    }

    private static void putTime(ObjectNode n, String field, Long millis) {
        if (millis == null) {
            n.putNull(field);
        } else {
            n.put(field, OutputLayout.isoSeconds(millis));
        }
    }

    public static byte[] toBytes(ObjectNode snapshot) throws IOException {
        return MAPPER.writeValueAsBytes(snapshot);
    }
}
