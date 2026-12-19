package io.pageview.monitoring;

import io.pageview.monitoring.store.InMemoryObjectStore;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;

import static io.pageview.monitoring.Fixtures.agg;
import static io.pageview.monitoring.Fixtures.raw;
import static io.pageview.monitoring.Fixtures.visit;
import static org.assertj.core.api.Assertions.assertThat;

class DuckChecksTest {

    // Lookback of 10 minutes from 11:03:20 covers 10:53 .. 11:02 and so two event hours.
    private static final long NOW = Instant.parse("2026-12-12T11:03:20Z").toEpochMilli();
    private static final long M1058 = Instant.parse("2026-12-12T10:58:00Z").toEpochMilli();
    private static final long M1101 = Instant.parse("2026-12-12T11:01:00Z").toEpochMilli();

    private final InMemoryObjectStore store = new InMemoryObjectStore();

    private DuckChecks.Result read(DuckChecks.Budget budget) throws Exception {
        try (var duck = new DuckChecks()) {
            return duck.read(store, NOW, 10, budget);
        }
    }

    private static DuckChecks.Minute minute(DuckChecks.Result r, long start) {
        return r.minutes().stream().filter(m -> m.start() == start).findFirst().orElseThrow();
    }

    @Test
    void warmRefreshFetchesOnlyNewPartsAcrossOverlappingHours() throws Exception {
        raw(store, "kafka-0", visit(1, "SW19", M1058, 1), visit(2, "SW19", M1058, 2), visit(3, "N1", M1058, 3));
        raw(store, "kafka-1", visit(4, "N1", M1101, 4));
        agg(store, M1058, Map.of("SW19", 2, "N1", 1));
        // Not finished parts: in-progress and temporary recovery objects stay invisible.
        store.put("raw/date=2026-12-12/hour=11/partition=kafka-1/.part-9.parquet.inprogress.1", new byte[]{1});
        store.put("raw/date=2026-12-12/hour=11/partition=kafka-1/_part-9.parquet_tmp_1", new byte[]{1});

        var cold = read(DuckChecks.Budget.unlimited());
        assertThat(cold.complete()).isTrue();
        assertThat(cold.partsFetched()).isEqualTo(3);
        assertThat(minute(cold, M1058).rows()).containsExactly(
                new DuckChecks.Row("N1", 1, 1), new DuckChecks.Row("SW19", 2, 2));
        assertThat(minute(cold, M1101).published()).isFalse();
        assertThat(minute(cold, M1101).rawViews()).isEqualTo(1);

        var warm = read(DuckChecks.Budget.unlimited());
        assertThat(warm.partsFetched()).isZero();
        assertThat(warm.minutes()).isEqualTo(cold.minutes());

        // A late visit for 10:58 arrives in a new part of the earlier hour.
        raw(store, "kafka-2", visit(5, "SW19", M1058, 59));
        var late = read(DuckChecks.Budget.unlimited());
        assertThat(late.partsFetched()).isEqualTo(1);
        assertThat(minute(late, M1058).rows()).contains(new DuckChecks.Row("SW19", 3, 2));
    }

    @Test
    void aPartLostAfterListingPreventsPublication() throws Exception {
        var vanishing = new InMemoryObjectStore() {
            @Override
            public boolean download(String key, java.nio.file.Path target) {
                return false;
            }
        };
        agg(vanishing, M1058, Map.of("SW19", 1));
        try (var duck = new DuckChecks()) {
            assertThat(duck.read(vanishing, NOW, 10, DuckChecks.Budget.unlimited()).complete()).isFalse();
        }
    }

    @Test
    void budgetBoundsAColdRebuildAndLaterRefreshesCatchUp() throws Exception {
        for (int i = 0; i < 4; i++) {
            raw(store, "kafka-" + (i % 3), visit(i, "SW19", M1058, i));
        }
        var tiny = new DuckChecks.Budget(1, Duration.ofMinutes(1));
        for (int run = 1; run <= 4; run++) {
            var r = read(tiny);
            assertThat(r.partsFetched()).isEqualTo(1);
            assertThat(r.complete()).isEqualTo(run == 4);
        }
        var warm = read(tiny);
        assertThat(minute(warm, M1058).rawViews()).isEqualTo(4);
        assertThat(warm.partsFetched()).isZero();
    }
}
