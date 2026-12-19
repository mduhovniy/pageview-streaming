package io.pageview.monitoring;

import io.pageview.monitoring.snapshot.SnapshotBuilder;
import io.pageview.monitoring.store.InMemoryObjectStore;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class WatcherTest {

    private static final long NOW = Instant.parse("2026-12-12T10:05:40Z").toEpochMilli();
    private static final long TEN_02 = Instant.parse("2026-12-12T10:02:00Z").toEpochMilli();
    private static final long TEN_03 = Instant.parse("2026-12-12T10:03:00Z").toEpochMilli();

    private final InMemoryObjectStore store = new InMemoryObjectStore();
    private final Watcher watcher = new Watcher(store,
            new SnapshotBuilder(null, null, Clock.fixed(Instant.ofEpochMilli(NOW), ZoneOffset.UTC),
                    SnapshotBuilder.Options.defaults()),
            DuckChecks.Budget.unlimited(), Duration.ofSeconds(15));

    private double metric(String name) {
        return watcher.scrape().lines().filter(l -> l.startsWith(name + " ") || l.startsWith(name + "{"))
                .mapToDouble(l -> Double.parseDouble(l.substring(l.lastIndexOf(' ') + 1))).findFirst().orElseThrow();
    }

    @Test
    void conflictDoesNotReplaceTheLastCheckedMinute() {
        var good = new DuckChecks.Minute(TEN_02, 1, List.of(new DuckChecks.Row("N1", 3, 2)));
        var conflict = new DuckChecks.Minute(TEN_03, 2, List.of(new DuckChecks.Row("SW19", 1, 2)));
        watcher.updateMetrics(List.of(good, conflict), NOW);
        assertThat(metric("watch_negative_gaps_total")).isZero();
        assertThat(metric("watch_last_checked_minute_seconds")).isEqualTo(TEN_02 / 1000.0);
        assertThat(metric("watch_last_minute_raw_minus_live")).isEqualTo(1);
        assertThat(metric("watch_minutes_checked_total")).isEqualTo(1);
    }
}
