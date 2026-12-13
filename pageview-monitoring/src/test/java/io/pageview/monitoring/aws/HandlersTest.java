package io.pageview.monitoring.aws;

import io.pageview.common.store.InMemoryObjectStore;
import io.pageview.monitoring.snapshot.SnapshotBuilder;
import io.pageview.monitoring.snapshot.SnapshotPublisher;
import io.pageview.monitoring.snapshot.Sources;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class HandlersTest {

    private final InMemoryObjectStore store = InMemoryObjectStore.named("handlers-test");

    @AfterEach
    void drop() {
        InMemoryObjectStore.drop("handlers-test");
    }

    private static Map<String, Object> request(String method, String path, String query) {
        return query == null
                ? Map.of("rawPath", path, "requestContext", Map.of("http", Map.of("method", method)))
                : Map.of("rawPath", path, "rawQueryString", query, "requestContext", Map.of("http", Map.of("method", method)));
    }

    @Test
    void monitorPublishesAndDashboardServesIt() throws Exception {
        Clock clock = Clock.fixed(Instant.parse("2026-12-12T10:05:40Z"), ZoneOffset.UTC);
        MonitorHandler monitor = new MonitorHandler(store, List::of, Sources.Counters::unknown, clock,
                SnapshotBuilder.Options.defaults());
        // Event content is ignored: a repeated S3 notification recomputes the same snapshot.
        assertThat(monitor.handleRequest(Map.of("Records", List.of()))).containsEntry("outcome", "CREATED");
        assertThat(monitor.handleRequest(Map.of())).containsEntry("outcome", "REPLACED");

        DashboardHandler dashboard = new DashboardHandler(store);
        Map<String, Object> r = dashboard.handleRequest(request("GET", "/snapshot", null));
        assertThat(r.get("statusCode")).isEqualTo(200);
        assertThat((String) r.get("body")).contains("\"generated_at\":\"2026-12-12T10:05:40Z\"");
        assertThat(dashboard.handleRequest(request("GET", "/", null)).get("statusCode")).isEqualTo(200);
        assertThat(dashboard.handleRequest(request("POST", "/snapshot", null)).get("statusCode")).isEqualTo(405);
        assertThat(dashboard.handleRequest(request("GET", "/snapshot", "a=b")).get("statusCode")).isEqualTo(400);
        assertThat(dashboard.handleRequest(Map.of()).get("statusCode")).isEqualTo(405);
        assertThat(SnapshotPublisher.read(store)).isPresent();
    }

    @Test
    void lookbackCoversLongGraceAndDelayedArrivals() {
        var longest = MonitorHandler.options(Map.of("GRACE_SECONDS", "3600"));
        assertThat(longest.lookbackMinutes()).isEqualTo(65);
        assertThat(longest.staleAfter().toMinutes()).isEqualTo(63);
        assertThat(MonitorHandler.options(Map.of("LATE_DELAY_MINUTES", "30")).lookbackMinutes()).isEqualTo(35);
        assertThatThrownBy(() -> MonitorHandler.options(Map.of("GRACE_SECONDS", "3601")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void cloudWatchCountersCanResetAndMissingSamplesRemainUnknown() {
        var now = Instant.parse("2026-12-12T10:05:00Z");
        var old = software.amazon.awssdk.services.cloudwatch.model.Datapoint.builder()
                .timestamp(now.minusSeconds(60)).maximum(91.0).build();
        var reset = old.toBuilder().timestamp(now).maximum(0.0).build();
        assertThat(AwsSources.CloudWatchCounters.newest(List.of(reset, old))).isEqualTo(reset);
        assertThat(AwsSources.CloudWatchCounters.newest(List.of())).isNull();
    }

    @Test
    void configurationIsValidated() {
        assertThatThrownBy(() -> MonitorHandler.requireBucketUri(Map.of("OUTPUT_BUCKET", "s3://x"))).isInstanceOf(IllegalArgumentException.class);
        assertThat(MonitorHandler.requireBucketUri(Map.of("OUTPUT_BUCKET", "pv-demo-output"))).isEqualTo("s3://pv-demo-output/");
        assertThatThrownBy(() -> AwsSources.applications(Map.of("GENERATOR_APPLICATION", "g", "RAW_APPLICATION", "r")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(MonitorHandler.options(Map.of("GRACE_SECONDS", "10", "LATE_DELAY_MINUTES", "4")).settle().toMinutes()).isEqualTo(5);
    }
}
