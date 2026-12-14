package io.pageview.monitoring;

import io.pageview.common.OutputLayout;
import io.pageview.common.store.InMemoryObjectStore;
import io.pageview.common.traffic.PostcodeCatalogue;
import io.pageview.common.traffic.SyntheticTraffic;
import io.pageview.common.traffic.TrafficConfig;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Map;
import java.util.TreeMap;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProbeVerifierTest {
    private static final long MINUTE = Instant.parse("2026-12-31T23:59:00Z").toEpochMilli();
    private static final TrafficConfig CONFIG = new TrafficConfig(1, 0, 2, 0, 73);
    private final SyntheticTraffic traffic = new SyntheticTraffic(CONFIG, PostcodeCatalogue.standard());
    private final InMemoryObjectStore store = new InMemoryObjectStore();
    private final ProbeVerifier verifier = new ProbeVerifier(store, CONFIG);

    private String line(int ordinal) {
        return new String(traffic.plan(MINUTE, -ordinal).value(MINUTE / 1000), UTF_8) + "\n";
    }

    private void raw(int hoursLater, String lines) {
        String key = OutputLayout.rawHourKey(MINUTE + hoursLater * OutputLayout.HOUR_MS);
        store.createIfAbsent(key, lines.getBytes(UTF_8), Map.of());
    }

    private void aggregate(int originals) {
        Map<String, Integer> counts = new TreeMap<>();
        for (int i = 1; i <= originals; i++) {
            counts.merge(traffic.plan(MINUTE, -i).postcode(), 1, Integer::sum);
        }
        StringBuilder body = new StringBuilder();
        counts.forEach((pc, n) -> body.append("""
                {"postcode":"%s","window_start":"2026-12-31T23:59:00Z","pageviews":%d}
                """.formatted(pc, n)));
        store.createIfAbsent(OutputLayout.aggMinuteKey(MINUTE), body.toString().getBytes(UTF_8), Map.of());
    }

    @Test
    void waitsForPublicationAndFindsTheLateVisitAcrossTheYearBoundary() throws Exception {
        assertThat(verifier.checkMinute(MINUTE)).isFalse();
        aggregate(4);
        raw(1, line(1) + line(2) + line(3) + line(4));
        assertThat(verifier.checkMinute(MINUTE)).isFalse();
        raw(2, line(5) + new String(traffic.plan(0, 7).value(MINUTE / 1000 + 60), UTF_8) + "\n");
        assertThat(verifier.checkMinute(MINUTE)).isTrue();
    }

    @Test
    void sameCountsWithAlteredRawBytesCannotPass() throws Exception {
        aggregate(4);
        raw(0, line(1) + line(2) + line(3) + line(4) + line(5).replace("www.", "other."));
        assertThat(verifier.checkMinute(MINUTE)).isFalse();
    }

    @Test
    void failsIfTheDuplicateLeaksIntoTheArchive() {
        aggregate(4);
        raw(0, line(1) + line(1) + line(2) + line(3) + line(4) + line(5));
        assertThatThrownBy(() -> verifier.checkMinute(MINUTE)).hasMessageContaining("repeated probe visit");
    }

    @Test
    void failsIfTheLateVisitIsIncludedInTheFinalMinute() {
        aggregate(5);
        assertThatThrownBy(() -> verifier.checkMinute(MINUTE)).hasMessageContaining("four expected live visits");
    }

    @Test
    void recountDetectsAnUnrelatedVisitInsideTheReservedMinute() {
        aggregate(4);
        raw(0, line(1) + line(2) + line(3) + line(4) + line(5) + line(6));
        assertThatThrownBy(() -> verifier.checkMinute(MINUTE)).hasMessageContaining("Unexpected DuckDB recount");
    }
}
