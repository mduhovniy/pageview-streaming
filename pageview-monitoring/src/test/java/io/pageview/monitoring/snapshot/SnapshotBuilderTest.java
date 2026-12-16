package io.pageview.monitoring.snapshot;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.pageview.common.OutputLayout;
import io.pageview.common.store.InMemoryObjectStore;
import io.pageview.common.store.ObjectStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class SnapshotBuilderTest {

    // 10:05:40 UTC. Lookback covers 09:55 .. 10:04.
    private static final long NOW = Instant.parse("2026-12-12T10:05:40Z").toEpochMilli();
    private static final long TEN_02 = Instant.parse("2026-12-12T10:02:00Z").toEpochMilli();
    private static final long TEN_03 = Instant.parse("2026-12-12T10:03:00Z").toEpochMilli();
    private static final long TEN_04 = Instant.parse("2026-12-12T10:04:00Z").toEpochMilli();

    private final InMemoryObjectStore store = InMemoryObjectStore.named("snapshot-test");
    private final Clock clock = Clock.fixed(Instant.ofEpochMilli(NOW), ZoneOffset.UTC);
    private final Sources.HealthSource allRunning = () -> List.of(
            new Sources.JobHealth("generator", "RUNNING", clock.instant()),
            new Sources.JobHealth("raw", "RUNNING", clock.instant()),
            new Sources.JobHealth("aggregation", "RUNNING", clock.instant()));
    private final Sources.CounterSource counters = () ->
            new Sources.Counters(3L, 1L, 0L, 0L, "records", Instant.ofEpochMilli(NOW));

    @AfterEach
    void drop() {
        InMemoryObjectStore.drop("snapshot-test");
    }

    private ObjectNode build(Sources.HealthSource health) throws Exception {
        return new SnapshotBuilder(store, health, counters, clock, SnapshotBuilder.Options.defaults()).build();
    }

    private ObjectNode buildWithProbe(long minute) throws Exception {
        Sources.CounterSource probe = () -> new Sources.Counters(1L, 1L, 0L, 0L, "ms", clock.instant(), minute / 1000);
        return new SnapshotBuilder(store, allRunning, probe, clock, SnapshotBuilder.Options.defaults()).build();
    }

    private void raw(String... lines) {
        String body = String.join("\n", lines) + "\n";
        store.createIfAbsent(OutputLayout.rawHourKey(NOW), body.getBytes(StandardCharsets.UTF_8), Map.of());
    }

    private static String visit(long user, String pc, long minuteMillis, int sec) {
        return "{\"user_id\":" + user + ",\"postcode\":\"" + pc + "\",\"webpage\":\"www.website.com/index.html\",\"timestamp\":"
                + (minuteMillis / 1000 + sec) + "}";
    }

    private void agg(long minute, Map<String, Integer> counts) {
        StringBuilder b = new StringBuilder();
        counts.entrySet().stream().sorted(Map.Entry.comparingByKey()).forEach(e -> b.append("{\"postcode\":\"")
                .append(e.getKey()).append("\",\"window_start\":\"").append(OutputLayout.isoSeconds(minute))
                .append("\",\"pageviews\":").append(e.getValue()).append("}\n"));
        store.createIfAbsent(OutputLayout.aggMinuteKey(minute), b.toString().getBytes(StandardCharsets.UTF_8), Map.of());
    }

    @Test
    void verifiedMinuteIsReportedSeparatelyFromTrafficAndRanking() throws Exception {
        raw(visit(1, "SW19", TEN_02, 0), visit(2, "SW19", TEN_02, 0), visit(3, "N1", TEN_03, 2));
        agg(TEN_02, Map.of("SW19", 2));
        agg(TEN_03, Map.of("N1", 1));
        var s = buildWithProbe(TEN_02);
        assertThat(s.at("/probe/raw").asLong()).isEqualTo(2);
        assertThat(s.at("/probe/live").asLong()).isEqualTo(2);
        assertThat(s.at("/totals/published_minutes").asLong()).isEqualTo(1);
        assertThat(s.at("/totals/raw").asLong()).isEqualTo(1);
        assertThat(s.at("/totals/live").asLong()).isEqualTo(1);
        assertThat(s.at("/leader/postcode").asText()).isEqualTo("N1");
    }

    @Test
    void stoppingTheGeneratorKeepsTheProbeOutOfLiveTraffic() throws Exception {
        raw(visit(1, "SW19", TEN_02, 0), visit(2, "N1", TEN_03, 2));
        agg(TEN_02, Map.of("SW19", 1));
        agg(TEN_03, Map.of("N1", 1));
        var previous = buildWithProbe(TEN_02);
        SnapshotPublisher.publish(store, previous);

        var stopped = build(() -> List.of(new Sources.JobHealth("generator", "READY", Instant.ofEpochMilli(NOW))));
        assertThat(stopped.at("/probe/raw").asLong()).isEqualTo(1);
        assertThat(stopped.at("/totals/live").asLong()).isEqualTo(1);
        assertThat(stopped.at("/totals/raw").asLong()).isEqualTo(1);
        assertThat(stopped.at("/leader/postcode").asText()).isEqualTo("N1");
    }

    @Test
    void liveCountStaysFinalAsTheProvisionalLabelExpires() throws Exception {
        raw(visit(1, "EH4", TEN_02, 0), visit(2, "EH4", TEN_02, 1));
        agg(TEN_02, Map.of("EH4", 1));
        long settled = TEN_02 + 60_000 + 5_000 + 180_000;
        for (long at : List.of(settled - 1, settled)) {
            var s = new SnapshotBuilder(store, allRunning, counters,
                    Clock.fixed(Instant.ofEpochMilli(at), ZoneOffset.UTC), SnapshotBuilder.Options.defaults()).build();
            assertThat(s.at("/totals/provisional").asBoolean()).isEqualTo(at < settled);
            assertThat(s.at("/latest_minute/raw").asLong()).isEqualTo(2L);
            assertThat(s.at("/latest_minute/live").asLong()).isEqualTo(1L);
            assertThat(s.at("/latest_minute/gap").asLong()).isEqualTo(1L);
        }
    }

    @Test
    void postcodeRankingsKeepDistinctUnitsInTheSameDistrict() throws Exception {
        raw(visit(1, "EH4 3YE", TEN_02, 1), visit(2, "EH4 3YE", TEN_02, 2), visit(3, "EH4 5AB", TEN_02, 3));
        agg(TEN_02, Map.of("EH4 3YE", 2, "EH4 5AB", 1));
        ObjectNode s = build(allRunning);
        assertThat(s.at("/leader/postcode").asText()).isEqualTo("EH4 3YE");
        assertThat(s.get("top_districts")).extracting(n -> n.get("postcode").asText())
                .containsExactly("EH4 3YE", "EH4 5AB");
        assertThat(s.at("/totals/gap_published_minutes").asLong()).isZero();
    }

    @Test
    void publishedMinutesGiveLeaderTopAndGap() throws Exception {
        raw(visit(1, "SW19", TEN_02, 1), visit(2, "SW19", TEN_02, 2), visit(3, "EC1", TEN_02, 3),
                visit(4, "SW19", TEN_03, 1), visit(5, "N1", TEN_03, 2), visit(6, "N1", TEN_03, 59),
                visit(7, "E1", TEN_04, 4));
        agg(TEN_02, Map.of("SW19", 2, "EC1", 1));
        agg(TEN_03, Map.of("SW19", 1, "N1", 1)); // N1 at :59 arrived after the cutoff
        ObjectNode s = build(allRunning);

        // 10:04 has raw visits but no object past its allowance.
        assertThat(s.get("status").asText()).isEqualTo("degraded");
        assertThat(s.at("/leader/postcode").asText()).isEqualTo("SW19");
        assertThat(s.at("/leader/pageviews").asLong()).isEqualTo(3);
        assertThat(s.at("/leader/share").asDouble()).isEqualTo(0.6);
        assertThat(s.get("top_districts")).extracting(n -> n.get("postcode").asText())
                .containsExactly("SW19", "EC1", "N1");
        assertThat(s.at("/latest_minute/minute").asText()).isEqualTo("2026-12-12T10:03:00Z");
        assertThat(s.at("/latest_minute/gap").asLong()).isEqualTo(1);
        assertThat(s.at("/totals/raw").asLong()).isEqualTo(7);
        assertThat(s.at("/totals/live").asLong()).isEqualTo(5);
        assertThat(s.at("/totals/gap_published_minutes").asLong()).isEqualTo(1);
        // The five-second grace and 30-second publication allowance expired at 10:05:35.
        JsonNode last = s.get("series").get(s.get("series").size() - 1);
        assertThat(last.get("minute").asText()).isEqualTo("2026-12-12T10:04:00Z");
        assertThat(last.get("state").asText()).isEqualTo("missing");
        assertThat(s.at("/totals/missing_minutes").asLong()).isEqualTo(1);
        assertThat(s.at("/counters/duplicates").asLong()).isEqualTo(3);
    }

    @Test
    void recentlyPublishedMinuteIsProvisionalAndHealthy() throws Exception {
        raw(visit(1, "SW19", TEN_03, 1));
        agg(TEN_03, Map.of("SW19", 1));
        agg(TEN_04, Map.of());
        ObjectNode s = build(allRunning);
        assertThat(s.get("status").asText()).isEqualTo("ok");
        JsonNode m = s.get("series").get(s.get("series").size() - 2);
        assertThat(m.get("provisional").asBoolean()).isTrue();
        assertThat(s.at("/totals/provisional").asBoolean()).isTrue();
    }

    @Test
    void storageFailureIsUnknownNotZero() throws Exception {
        ObjectStore broken = new ObjectStore() {
            public Optional<ObjectInfo> head(String key) { throw new IllegalStateException("down"); }
            public Optional<StoredObject> get(String key) { throw new IllegalStateException("down"); }
            public boolean createIfAbsent(String key, byte[] body, Map<String, String> metadata) { return false; }
            public boolean replaceIfMatch(String key, byte[] body, Map<String, String> metadata, String etag) { return false; }
            public List<String> list(String prefix) { return List.of(); }
            public void close() { }
        };
        ObjectNode s = new SnapshotBuilder(broken, allRunning, counters, clock, SnapshotBuilder.Options.defaults()).build();
        assertThat(s.get("status").asText()).isEqualTo("unknown");
        assertThat(s.get("totals").isNull()).isTrue();
        assertThat(s.get("latest_minute").isNull()).isTrue();
    }

    @Test
    void noTrafficIsIdleAndAStoppedJobDegrades() throws Exception {
        assertThat(build(allRunning).get("status").asText()).isEqualTo("idle");
        Sources.HealthSource genStopped = () -> List.of(
                new Sources.JobHealth("generator", "FAILED", Instant.ofEpochMilli(NOW)),
                new Sources.JobHealth("raw", "RUNNING", Instant.ofEpochMilli(NOW)),
                new Sources.JobHealth("aggregation", "RUNNING", Instant.ofEpochMilli(NOW)));
        assertThat(build(genStopped).get("status").asText()).isEqualTo("degraded");
    }

    @Test
    void firstUnpublishedMinuteAgesFromItsEndInsteadOfTheLookbackStart() throws Exception {
        raw(visit(1, "SW19", TEN_04, 1));
        assertThat(build(allRunning).path("status").asText()).isEqualTo("degraded");
        var later = Clock.offset(clock, Duration.ofMinutes(3));
        var snapshot = new SnapshotBuilder(store, allRunning, counters, later, SnapshotBuilder.Options.defaults()).build();
        assertThat(snapshot.path("status").asText()).isEqualTo("stale");
    }

    @Test
    void oldOutputIsStale() throws Exception {
        long m = Instant.parse("2026-12-12T09:56:00Z").toEpochMilli();
        raw(visit(1, "SW19", m, 1), visit(2, "SW19", TEN_04, 1));
        agg(m, Map.of("SW19", 1));
        assertThat(build(allRunning).get("status").asText()).isEqualTo("stale");
    }

    @Test
    void unavailableHealthAndCountersAreUnknown() throws Exception {
        ObjectNode s = new SnapshotBuilder(store, () -> { throw new IllegalStateException("no rest"); },
                () -> { throw new IllegalStateException("no prom"); }, clock, SnapshotBuilder.Options.defaults()).build();
        assertThat(s.get("jobs")).allSatisfy(j -> assertThat(j.get("state").asText()).isEqualTo("UNKNOWN"));
        assertThat(s.at("/counters/duplicates").isNull()).isTrue();
    }

    @Test
    void snapshotCarriesNoIdentifiersOrKeys() throws Exception {
        raw(visit(424242, "SW19", TEN_02, 1));
        agg(TEN_02, Map.of("SW19", 1));
        String json = new String(SnapshotBuilder.toBytes(build(allRunning)), StandardCharsets.UTF_8);
        assertThat(json).doesNotContain("424242", "user_id", "raw/", "agg/", "arn:", "webpage", "event_id");
    }
}
