package io.pageview.monitoring.aws;

import io.pageview.common.Settings;
import io.pageview.monitoring.DuckChecks;
import io.pageview.monitoring.store.InMemoryObjectStore;
import io.pageview.monitoring.snapshot.SnapshotBuilder;
import io.pageview.monitoring.snapshot.Sources;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class HandlersTest {

    private final InMemoryObjectStore store = new InMemoryObjectStore();

    private static Map<String, Object> request(String method, String path, String query) {
        return query == null
                ? Map.of("rawPath", path, "requestContext", Map.of("http", Map.of("method", method)))
                : Map.of("rawPath", path, "rawQueryString", query, "requestContext", Map.of("http", Map.of("method", method)));
    }

    @Test
    void monitorPublishesAndDashboardServesIt() throws Exception {
        Clock clock = Clock.fixed(Instant.parse("2026-12-12T10:05:40Z"), ZoneOffset.UTC);
        var snapshots = new SnapshotBuilder(List::of, Sources.Counters::unknown, clock, SnapshotBuilder.Options.defaults());
        var monitor = new MonitorHandler(store, snapshots, DuckChecks.Budget.unlimited());
        // Event content is ignored: every scheduled run refreshes the same way.
        assertThat(monitor.handleRequest(Map.of())).containsEntry("state", "ok");
        assertThat(monitor.handleRequest(Map.of())).containsEntry("state", "ok").containsEntry("parts_fetched", 0);

        DashboardHandler dashboard = new DashboardHandler(store);
        Map<String, Object> r = dashboard.handleRequest(request("GET", "/snapshot", null));
        assertThat(r.get("statusCode")).isEqualTo(200);
        assertThat((String) r.get("body")).contains("\"generated_at\":\"2026-12-12T10:05:40Z\"");
        assertThat(dashboard.handleRequest(request("GET", "/", null)).get("statusCode")).isEqualTo(200);
        assertThat(dashboard.handleRequest(request("POST", "/snapshot", null)).get("statusCode")).isEqualTo(405);
        assertThat(dashboard.handleRequest(request("GET", "/snapshot", "a=b")).get("statusCode")).isEqualTo(400);
        assertThat(dashboard.handleRequest(Map.of()).get("statusCode")).isEqualTo(405);
    }

    @Test
    void lookbackCoversLongGraceAndDelayedArrivals() {
        var longest = MonitorHandler.options(Settings.of(Map.of("GRACE_SECONDS", "3600")));
        assertThat(longest.lookbackMinutes()).isEqualTo(65);
        assertThat(longest.staleAfter().toMinutes()).isEqualTo(63);
        assertThat(MonitorHandler.options(Settings.of(Map.of("LATE_DELAY_MINUTES", "30"))).lookbackMinutes()).isEqualTo(35);
        assertThatThrownBy(() -> MonitorHandler.options(Settings.of(Map.of("GRACE_SECONDS", "3601"))))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
