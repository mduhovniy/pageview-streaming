package io.pageview.monitoring.aws;

import io.pageview.monitoring.snapshot.Sources;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.cloudwatch.CloudWatchClient;
import software.amazon.awssdk.services.cloudwatch.model.Dimension;
import software.amazon.awssdk.services.cloudwatch.model.Datapoint;
import software.amazon.awssdk.services.cloudwatch.model.Statistic;
import software.amazon.awssdk.services.kinesisanalyticsv2.KinesisAnalyticsV2Client;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Read the status of each application and the latest CloudWatch samples for this run only. */
public final class AwsSources {

    private AwsSources() {
    }

    /** Logical job name to Managed Flink application name, from the function's environment. */
    public static Map<String, String> applications(Map<String, String> env) {
        Map<String, String> apps = new LinkedHashMap<>();
        apps.put("generator", require(env, "GENERATOR_APPLICATION"));
        apps.put("raw", require(env, "RAW_APPLICATION"));
        apps.put("aggregation", require(env, "AGG_APPLICATION"));
        return apps;
    }

    private static String require(Map<String, String> env, String key) {
        String v = env.get(key);
        if (v == null || !v.matches("[A-Za-z0-9_.-]{1,128}")) {
            throw new IllegalArgumentException(key + " must be a Managed Flink application name");
        }
        return v;
    }

    public record ManagedFlink(Region region, Map<String, String> applications) implements Sources.HealthSource {
        @Override
        public List<Sources.JobHealth> jobs() {
            List<Sources.JobHealth> out = new ArrayList<>();
            try (KinesisAnalyticsV2Client c = KinesisAnalyticsV2Client.builder().region(region)
                    .httpClientBuilder(UrlConnectionHttpClient.builder()).build()) {
                for (var e : applications.entrySet()) {
                    String state;
                    try {
                        state = c.describeApplication(b -> b.applicationName(e.getValue()))
                                .applicationDetail().applicationStatusAsString();
                    } catch (RuntimeException ex) {
                        state = "UNKNOWN";
                    }
                    out.add(new Sources.JobHealth(e.getKey(), state, Instant.now()));
                }
            }
            return out;
        }
    }

    /** Counters are per aggregation attempt. Return null when a sample is absent, never a fabricated zero. */
    public record CloudWatchCounters(Region region, String aggregation, String stream, String generator) implements Sources.CounterSource {
        @Override
        public Sources.Counters counters() {
            Instant end = Instant.now();
            Dimension app = Dimension.builder().name("Application").value(aggregation).build();
            Dimension shard = Dimension.builder().name("StreamName").value(stream).build();
            try (CloudWatchClient c = CloudWatchClient.builder().region(region)
                    .httpClientBuilder(UrlConnectionHttpClient.builder()).build()) {
                var gen = Dimension.builder().name("Application").value(generator).build();
                var probe = latest(c, end, "AWS/KinesisAnalytics", gen, "ProbeMinute");
                Datapoint dups = latest(c, end, "AWS/KinesisAnalytics", app, "VisitDuplicates");
                Datapoint late = latest(c, end, "AWS/KinesisAnalytics", app, "VisitLate");
                Datapoint invalid = latest(c, end, "AWS/KinesisAnalytics", app, "VisitInvalid");
                Datapoint lag = latest(c, end, "AWS/Kinesis", shard, "GetRecords.IteratorAgeMilliseconds");
                Instant sampled = java.util.stream.Stream.of(dups, late, invalid, lag)
                        .filter(java.util.Objects::nonNull).map(Datapoint::timestamp).min(Instant::compareTo).orElse(null);
                return new Sources.Counters(value(dups), value(late), value(invalid),
                        value(lag), lag == null ? null : "ms", sampled, value(probe));
            }
        }

        private static Datapoint latest(CloudWatchClient c, Instant end, String namespace, Dimension dimension,
                                        String metric) {
            var response = c.getMetricStatistics(b -> b.namespace(namespace).metricName(metric)
                    .dimensions(dimension).startTime(end.minus(Duration.ofMinutes(5))).endTime(end)
                    .period(60).statistics(Statistic.MAXIMUM));
            return newest(response.datapoints());
        }

        static Datapoint newest(List<Datapoint> points) {
            // CloudWatch does not guarantee chronological order. Counters may reset on restart.
            return points.stream().filter(p -> p.timestamp() != null && p.maximum() != null)
                    .max(java.util.Comparator.comparing(Datapoint::timestamp)).orElse(null);
        }

        private static Long value(Datapoint point) {
            return point == null ? null : Math.round(point.maximum());
        }
    }
}
