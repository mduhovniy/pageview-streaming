package io.pageview.monitoring;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.pageview.common.OutputLayout;
import io.pageview.common.store.ObjectStore;

import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

/**
 * Verifies a completed fixture run against its ledger ({@code fixtures/latest.json} or a given run id):
 * <ol>
 *   <li>the minute object exists and holds exactly the expected rows, in postcode order;</li>
 *   <li>the raw hour object holds each unique fixture visit exactly once, byte for byte;</li>
 *   <li>an independent DuckDB recount from raw explains the gap to the live counts by the late visits.</li>
 * </ol>
 * Waits for each expected key independently, up to a timeout. Returns the number of failed checks.
 */
public final class FixtureVerifier {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final DateTimeFormatter BROKER_TIME = DateTimeFormatter.ofPattern("HH:mm:ss.SSS")
            .withZone(ZoneOffset.UTC);

    private final ObjectStore store;
    private final Duration timeout;
    private final PrintStream out;

    public FixtureVerifier(ObjectStore store, Duration timeout, PrintStream out) {
        this.store = store;
        this.timeout = timeout;
        this.out = out;
    }

    public int verify(String runId) throws Exception {
        Instant deadline = Instant.now().plus(timeout);
        String manifestKey = OutputLayout.FIXTURE_PREFIX + (runId == null ? "latest" : runId) + ".json";
        out.printf("Waiting up to %ds for %s%n", timeout.toSeconds(), manifestKey);
        byte[] manifestBytes = await(manifestKey, deadline, null).orElse(null);
        if (manifestBytes == null) {
            out.println("FAIL  no fixture manifest. Is the generator running in fixture mode?");
            return 1;
        }
        JsonNode m = MAPPER.readTree(manifestBytes);
        JsonNode exp = m.get("expected");
        out.printf("Fixture run %s, minute %s, cutoff %s, grace %ss%n", m.get("run_id").asText(),
                m.get("minute_start").asText(), m.get("cutoff").asText(), m.get("grace_seconds").asText());
        if (m.get("timing_miss").asBoolean()) {
            out.println("WARN  timing miss: a delivery's broker time crossed a boundary differently from the design.");
            out.println("      Expectations below follow the observed broker timestamps.");
        }
        printLedger(m);

        int failures = 0;
        Path tmp = Files.createTempDirectory("verify");

        // 1. Minute object
        String aggKey = exp.get("agg_key").asText();
        StringBuilder expectedAgg = new StringBuilder();
        for (JsonNode r : exp.get("agg_rows")) {
            expectedAgg.append(r.toString()).append('\n');
        }
        Optional<byte[]> agg = await(aggKey, deadline, null);
        Path aggFile = null;
        if (agg.isEmpty()) {
            failures++;
            out.printf("FAIL  %s did not appear before the timeout%n", aggKey);
        } else {
            aggFile = DuckChecks.download(agg.get(), tmp, aggKey);
            String actual = new String(agg.get(), StandardCharsets.UTF_8);
            if (actual.contentEquals(expectedAgg)) {
                out.printf("PASS  %s holds %d rows as expected%n", aggKey, exp.get("agg_rows").size());
            } else {
                failures++;
                out.printf("FAIL  %s content differs%n  expected:%n%s  actual:%n%s", aggKey, indent(expectedAgg.toString()),
                        indent(actual));
            }
        }

        // 2. Raw hour objects: each unique fixture visit exactly once, byte for byte
        Map<String, Integer> expectedLines = new TreeMap<>();
        for (JsonNode l : exp.get("raw_lines")) {
            expectedLines.merge(l.asText(), 1, Integer::sum);
        }
        Set<Long> fixtureUsers = new LinkedHashSet<>();
        for (JsonNode d : m.get("deliveries")) {
            fixtureUsers.add(MAPPER.readTree(d.get("value").asText()).get("user_id").asLong());
        }
        List<Path> rawFiles = new ArrayList<>();
        Map<String, Integer> actualLines = new HashMap<>();
        for (JsonNode k : exp.get("raw_keys")) {
            String key = k.asText();
            // A raw snapshot is refreshed in place; wait until it contains every expected line.
            Optional<byte[]> raw = await(key, deadline, body -> countFixtureLines(body, expectedLines.keySet())
                    >= expectedLines.values().stream().mapToInt(Integer::intValue).sum());
            if (raw.isEmpty()) {
                raw = store.get(key).map(ObjectStore.StoredObject::body);
            }
            if (raw.isEmpty()) {
                failures++;
                out.printf("FAIL  %s did not appear before the timeout%n", key);
                continue;
            }
            rawFiles.add(DuckChecks.download(raw.get(), tmp, key));
            for (String line : new String(raw.get(), StandardCharsets.UTF_8).split("\n", -1)) {
                if (expectedLines.containsKey(line)) {
                    actualLines.merge(line, 1, Integer::sum);
                }
            }
        }
        if (!rawFiles.isEmpty()) {
            int expectedRows = exp.get("raw_rows").asInt();
            int actualRows = actualLines.values().stream().mapToInt(Integer::intValue).sum();
            if (actualLines.equals(expectedLines)) {
                out.printf("PASS  raw holds the %d unique fixture visits byte for byte (duplicate suppressed)%n", actualRows);
            } else {
                failures++;
                out.printf("FAIL  raw holds %d fixture rows, expected %d%n", actualRows, expectedRows);
            }
        }

        // 3. Independent DuckDB recount
        if (aggFile != null && !rawFiles.isEmpty()) {
            long minuteStart = Instant.parse(m.get("minute_start").asText()).getEpochSecond();
            try (DuckChecks duck = new DuckChecks()) {
                List<DuckChecks.Row> rows = duck.compareMinute(rawFiles, aggFile, minuteStart, fixtureUsers);
                out.println();
                out.println("  DuckDB recount for the fixture minute");
                out.printf("  %-8s %9s %10s %5s%n", "postcode", "raw_views", "live_views", "gap");
                long gap = 0;
                for (DuckChecks.Row r : rows) {
                    out.printf("  %-8s %9d %10d %5d%n", r.postcode(), r.rawViews(), r.liveViews(), r.gap());
                    gap += r.gap();
                }
                out.println();
                long late = exp.get("late_visits").asLong();
                if (gap == late && rows.stream().allMatch(r -> r.gap() >= 0)) {
                    out.printf("PASS  raw minus live = %d, equal to the late visits in the ledger%n", gap);
                } else {
                    failures++;
                    out.printf("FAIL  raw minus live = %d, ledger has %d late visits%n", gap, late);
                }
            }
        }
        out.println(failures == 0 ? "RESULT: PASS" : "RESULT: FAIL (" + failures + " checks)");
        return failures;
    }

    private void printLedger(JsonNode m) {
        out.printf("  %-3s %-5s %-21s %-13s %-9s %-9s%n", "id", "pc", "event_time", "broker_time", "designed", "observed");
        for (JsonNode d : m.get("deliveries")) {
            out.printf("  %-3s %-5s %-21s %-13s %-9s %-9s%n", d.get("label").asText(), d.get("postcode").asText(),
                    d.get("event_time").asText(),
                    BROKER_TIME.format(Instant.ofEpochMilli(d.get("broker_timestamp_ms").asLong())),
                    d.get("designed_outcome").asText(), d.get("observed_outcome").asText());
        }
    }

    private static int countFixtureLines(byte[] body, Set<String> lines) {
        int n = 0;
        for (String l : new String(body, StandardCharsets.UTF_8).split("\n", -1)) {
            if (lines.contains(l)) {
                n++;
            }
        }
        return n;
    }

    private Optional<byte[]> await(String key, Instant deadline, java.util.function.Predicate<byte[]> ready)
            throws InterruptedException {
        while (true) {
            Optional<byte[]> body = store.get(key).map(ObjectStore.StoredObject::body);
            if (body.isPresent() && (ready == null || ready.test(body.get()))) {
                return body;
            }
            if (Instant.now().isAfter(deadline)) {
                return Optional.empty();
            }
            Thread.sleep(2_000);
        }
    }

    private static String indent(String s) {
        return s.lines().map(l -> "    " + l + "\n").reduce("", String::concat);
    }
}
