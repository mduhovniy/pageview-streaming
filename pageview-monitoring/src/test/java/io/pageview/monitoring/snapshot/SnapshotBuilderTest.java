package io.pageview.monitoring.snapshot;

import io.pageview.monitoring.DuckChecks;
import io.pageview.monitoring.DuckChecks.Minute;
import io.pageview.monitoring.DuckChecks.Row;
import io.pageview.monitoring.Refresh;
import io.pageview.monitoring.store.InMemoryObjectStore;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SnapshotBuilderTest {
    private static final Clock CLOCK = Clock.fixed(Instant.parse("2026-12-12T10:06:10Z"), ZoneOffset.UTC);
    private static final long OLD = Instant.parse("2026-12-12T10:02:00Z").toEpochMilli();
    private static final long RECENT = OLD + 120_000;
    private final SnapshotBuilder builder = new SnapshotBuilder(
            () -> Sources.JOBS.stream().map(job -> new Sources.JobHealth(job, "RUNNING", CLOCK.instant())).toList(),
            Sources.Counters::unknown, CLOCK, SnapshotBuilder.Options.defaults());

    @Test
    void quietFinalWindowStaysOpenWithoutAnotherEvent() {
        var last = new Minute(OLD, 0, List.of(new Row("SW19", 1, 0)));
        var snapshot = builder.build(CLOCK.millis(), List.of(last));
        assertThat(snapshot.path("status").asText()).isEqualTo("idle");
        assertThat(snapshot.at("/series/0/state").asText()).isEqualTo("open");
        assertThat(snapshot.at("/totals/missing_minutes").asInt()).isZero();
    }

    @Test
    void newRawTrafficWithoutProgressIsStale() {
        var first = new Minute(OLD, 1, List.of(new Row("SW19", 1, 1)));
        var next = new Minute(RECENT, 0, List.of(new Row("N1", 1, 0)));
        assertThat(builder.build(CLOCK.millis(), List.of(first, next)).path("status").asText()).isEqualTo("stale");
    }

    @Test
    void oldConflictIsDegradedEvenBeforeRawArrives() {
        var conflict = new Minute(OLD, 2, List.of(new Row("N1", 0, 100)));
        var snapshot = builder.build(CLOCK.millis(), List.of(conflict));
        assertThat(snapshot.path("status").asText()).isEqualTo("degraded");
        assertThat(snapshot.at("/series/0/gap").isNull()).isTrue();
        assertThat(snapshot.at("/totals/live").asLong()).isZero();
        assertThat(snapshot.get("leader").isNull()).isTrue();
    }

    @Test
    void rankingsUseLiveCountsAndOnlyPublishedMinutesContributeToTheGap() {
        var missing = new Minute(OLD, 0, List.of(new Row("SE1", 20, 0)));
        var published = new Minute(RECENT, 1, List.of(new Row("N1", 2, 1), new Row("SW19", 3, 3)));
        var snapshot = builder.build(CLOCK.millis(), List.of(missing, published));
        assertThat(snapshot.path("status").asText()).isEqualTo("degraded");
        assertThat(snapshot.at("/leader/postcode").asText()).isEqualTo("SW19");
        assertThat(snapshot.at("/totals/raw").asLong()).isEqualTo(25);
        assertThat(snapshot.at("/totals/live").asLong()).isEqualTo(4);
        assertThat(snapshot.at("/totals/gap_published_minutes").asLong()).isEqualTo(1);
    }

    @Test
    void aFailedRefreshKeepsTheLastGoodSnapshot() throws Exception {
        var store = new InMemoryObjectStore();
        var budget = DuckChecks.Budget.unlimited();
        Refresh.run(store, builder, budget);
        byte[] good = store.get(SnapshotPublisher.KEY).orElseThrow().body();
        store.put("raw/date=2026-12-12/hour=10/partition=kafka-1/part-broken-0.parquet", new byte[]{1});
        assertThatThrownBy(() -> Refresh.run(store, builder, budget));
        assertThat(store.get(SnapshotPublisher.KEY).orElseThrow().body()).isEqualTo(good);
    }
}
