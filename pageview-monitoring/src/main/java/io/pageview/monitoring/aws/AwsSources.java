package io.pageview.monitoring.aws;

import io.pageview.common.Settings;
import io.pageview.monitoring.snapshot.Sources;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.cloudwatch.CloudWatchClient;
import software.amazon.awssdk.services.cloudwatch.model.Datapoint;
import software.amazon.awssdk.services.cloudwatch.model.Dimension;
import software.amazon.awssdk.services.cloudwatch.model.Statistic;
import software.amazon.awssdk.services.kinesisanalyticsv2.KinesisAnalyticsV2Client;

import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Stream;

/** The monitor reuses both SDK clients across warm Lambda invocations. */
final class AwsSources implements Sources.HealthSource, Sources.CounterSource {
    private final KinesisAnalyticsV2Client flink;
    private final CloudWatchClient cloudWatch;
    private final Map<String, String> applications;
    private final Dimension aggregation;
    private final Dimension stream;

    AwsSources(Settings settings) {
        Region region = Region.of(settings.get("AWS_REGION", "eu-west-1"));
        applications = Map.of("generator", settings.require("GENERATOR_APPLICATION"),
                "raw", settings.require("RAW_APPLICATION"), "aggregation", settings.require("AGG_APPLICATION"));
        aggregation = Dimension.builder().name("Application").value(applications.get("aggregation")).build();
        stream = Dimension.builder().name("StreamName").value(settings.require("STREAM_NAME")).build();
        flink = KinesisAnalyticsV2Client.builder().region(region)
                .httpClientBuilder(UrlConnectionHttpClient.builder()).build();
        cloudWatch = CloudWatchClient.builder().region(region)
                .httpClientBuilder(UrlConnectionHttpClient.builder()).build();
    }

    @Override
    public List<Sources.JobHealth> jobs() {
        return Sources.JOBS.stream().map(job -> {
            String state;
            try {
                state = flink.describeApplication(b -> b.applicationName(applications.get(job)))
                        .applicationDetail().applicationStatusAsString();
            } catch (RuntimeException unavailable) {
                state = "UNKNOWN";
            }
            return new Sources.JobHealth(job, state, Instant.now());
        }).toList();
    }

    @Override
    public Sources.Counters counters() {
        Instant now = Instant.now();
        var duplicates = latest(now, "AWS/KinesisAnalytics", aggregation, "VisitDuplicates", Statistic.SUM);
        var late = latest(now, "AWS/KinesisAnalytics", aggregation, "VisitLate", Statistic.SUM);
        var invalid = latest(now, "AWS/KinesisAnalytics", aggregation, "VisitInvalid", Statistic.SUM);
        var lag = latest(now, "AWS/Kinesis", stream, "GetRecords.IteratorAgeMilliseconds", Statistic.MAXIMUM);
        Instant sampled = Stream.of(duplicates, late, invalid, lag).filter(Objects::nonNull)
                .map(Datapoint::timestamp).min(Instant::compareTo).orElse(null);
        return new Sources.Counters(sum(duplicates), sum(late), sum(invalid),
                lag == null ? null : Math.round(lag.maximum()), lag == null ? null : "ms", sampled);
    }

    private Datapoint latest(Instant now, String namespace, Dimension dimension, String name, Statistic statistic) {
        // CloudWatch can return points out of order. A restarted job can have smaller counters.
        return cloudWatch.getMetricStatistics(b -> b.namespace(namespace).metricName(name)
                        .dimensions(dimension).startTime(now.minus(Duration.ofMinutes(5))).endTime(now)
                        .period(60).statistics(statistic))
                .datapoints().stream()
                .filter(p -> p.timestamp() != null && (statistic == Statistic.SUM ? p.sum() : p.maximum()) != null)
                .max(Comparator.comparing(Datapoint::timestamp)).orElse(null);
    }

    private static Long sum(Datapoint point) {
        return point == null ? null : Math.round(point.sum());
    }
}
