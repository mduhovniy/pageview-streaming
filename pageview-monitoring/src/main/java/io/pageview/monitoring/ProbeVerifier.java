package io.pageview.monitoring;

import io.pageview.common.OutputLayout;
import io.pageview.common.store.ObjectStore;
import io.pageview.common.traffic.PostcodeCatalogue;
import io.pageview.common.traffic.SyntheticTraffic;
import io.pageview.common.traffic.TrafficConfig;
import io.pageview.monitoring.snapshot.LocalSources;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;

/** Check the isolated startup minute from the running Flink generator against both stored outputs. */
final class ProbeVerifier {
    private final ObjectStore store;
    private final SyntheticTraffic traffic;

    ProbeVerifier(ObjectStore store, TrafficConfig config) {
        this.store = store;
        this.traffic = new SyntheticTraffic(config, PostcodeCatalogue.standard());
    }

    boolean verify(LocalSources.Prometheus prometheus, Duration timeout) throws Exception {
        Instant deadline = Instant.now().plus(timeout);
        Long minute = null;
        System.out.printf("Waiting up to %ds for the Flink startup probe and its stored outputs%n", timeout.toSeconds());
        while (true) {
            if (minute == null) {
                Long seconds = prometheus.probeMinuteSeconds();
                if (seconds != null) {
                    minute = seconds * 1000;
                    System.out.println("Checking startup minute " + OutputLayout.isoSeconds(minute));
                }
            }
            if (minute != null && checkMinute(minute)) {
                System.out.println("RESULT: PASS");
                return true;
            }
            if (!Instant.now().isBefore(deadline)) {
                System.err.println(minute == null ? "FAIL  No startup minute reported by the generator"
                        : "FAIL  Missing startup output. Check the original SEED and that LocalStack still has the data.");
                return false;
            }
            Thread.sleep(2_000);
        }
    }

    /** A missing minute or a partial raw refresh can still catch up. A published minute is final. */
    boolean checkMinute(long minute) throws Exception {
        String aggKey = OutputLayout.aggMinuteKey(minute);
        var agg = store.get(aggKey);
        if (agg.isEmpty()) {
            return false;
        }
        Map<String, Integer> expectedLines = new HashMap<>();
        Map<String, Integer> live = new TreeMap<>();
        for (int i = 1; i <= 5; i++) {
            var visit = traffic.probeVisit(minute, i);
            expectedLines.merge(new String(visit.value(minute / 1000), StandardCharsets.UTF_8), 1, Integer::sum);
            if (i <= 4) {
                live.merge(visit.postcode(), 1, Integer::sum);
            }
        }
        StringBuilder rows = new StringBuilder();
        live.forEach((postcode, count) -> rows.append("{\"postcode\":\"").append(postcode)
                .append("\",\"window_start\":\"").append(OutputLayout.isoSeconds(minute))
                .append("\",\"pageviews\":").append(count).append("}\n"));
        if (!Arrays.equals(agg.get().body(), rows.toString().getBytes(StandardCharsets.UTF_8))) {
            throw new IllegalStateException(aggKey + " differs from the four expected live visits. Check SEED and grace.");
        }

        // Raw is partitioned by arrival hour. A grace of up to one hour can push the last visit two hours ahead.
        Map<String, byte[]> raw = new HashMap<>();
        Map<String, Integer> found = new HashMap<>();
        long firstHour = OutputLayout.hourStart(minute);
        for (long h = firstHour; h <= firstHour + 2 * OutputLayout.HOUR_MS; h += OutputLayout.HOUR_MS) {
            String key = OutputLayout.rawHourKey(h);
            store.get(key).ifPresent(object -> {
                raw.put(key, object.body());
                new String(object.body(), StandardCharsets.UTF_8).lines().filter(expectedLines::containsKey)
                        .forEach(line -> found.merge(line, 1, Integer::sum));
            });
        }
        if (!found.equals(expectedLines)) {
            if (found.entrySet().stream().anyMatch(e -> e.getValue() > expectedLines.get(e.getKey()))) {
                throw new IllegalStateException("The raw archive contains a repeated probe visit");
            }
            return false;
        }

        Path tmp = Files.createTempDirectory("verify");
        try (DuckChecks duck = new DuckChecks()) {
            var paths = new ArrayList<Path>();
            for (var file : raw.entrySet()) {
                paths.add(DuckChecks.download(file.getValue(), tmp, file.getKey()));
            }
            Path aggFile = DuckChecks.download(agg.get().body(), tmp, aggKey);
            var counts = duck.compareMinute(paths, aggFile, minute / 1000);
            long archived = counts.stream().mapToLong(DuckChecks.Row::rawViews).sum();
            long counted = counts.stream().mapToLong(DuckChecks.Row::liveViews).sum();
            if (archived != 5 || counted != 4 || counts.stream().anyMatch(r -> r.gap() < 0)) {
                throw new IllegalStateException("Unexpected DuckDB recount: " + counts);
            }
            System.out.println("PASS  Five raw payloads and the sorted minute output match byte for byte");
            System.out.printf("PASS  DuckDB counted %d raw visits, %d live visits and one late visit%n", archived, counted);
            return true;
        } finally {
            DuckChecks.deleteDownloads(tmp);
        }
    }
}
