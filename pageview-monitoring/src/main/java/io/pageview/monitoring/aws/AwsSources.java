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
import java.time.temporal.ChronoUnit;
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
    private final int parallelism;
    private final Dimension stream;

    AwsSources(Settings settings) {
        Region region = Region.of(settings.get("AWS_REGION", "eu-west-1"));
        applications = Map.of("generator", settings.require("GENERATOR_APPLICATION"),
                "raw", settings.require("RAW_APPLICATION"), "aggregation", settings.require("AGG_APPLICATION"));
        aggregation = Dimension.builder().name("Application").value(applications.get("aggregation")).build();
        parallelism = settings.getInt("AGG_PARALLELISM", 3);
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
        Instant end = Instant.now().truncatedTo(ChronoUnit.MINUTES);
        var duplicates = latest(end, "AWS/KinesisAnalytics", "VisitDuplicates", Statistic.AVERAGE, aggregation);
        var late = latest(end, "AWS/KinesisAnalytics", "VisitLate", Statistic.AVERAGE, aggregation);
        var invalid = latest(end, "AWS/KinesisAnalytics", "VisitInvalid", Statistic.AVERAGE, aggregation,
                Dimension.builder().name("deserializer").value("deserializer").build());
        var lag = latest(end, "AWS/Kinesis", "GetRecords.IteratorAgeMilliseconds", Statistic.MAXIMUM, stream);
        Instant sampled = Stream.of(duplicates, late, invalid, lag).filter(Objects::nonNull)
                .map(Datapoint::timestamp).min(Instant::compareTo).orElse(null);
        return new Sources.Counters(estimate(duplicates), estimate(late), estimate(invalid),
                lag == null ? null : Math.round(lag.maximum()), lag == null ? null : "ms", sampled, true);
    }

    private Datapoint latest(Instant end, String namespace, String name, Statistic statistic, Dimension... dimensions) {
        return cloudWatch.getMetricStatistics(b -> b.namespace(namespace).metricName(name)
                        .dimensions(dimensions).startTime(end.minus(Duration.ofMinutes(5))).endTime(end)
                        .period(60).statistics(statistic, Statistic.SAMPLE_COUNT))
                .datapoints().stream()
                .filter(p -> p.timestamp() != null)
                .filter(p -> statistic == Statistic.MAXIMUM ? p.maximum() != null : usableCounter(p))
                .max(Comparator.comparing(Datapoint::timestamp)).orElse(null);
    }

    private boolean usableCounter(Datapoint point) {
        // During startup and shutdown some tasks can report more often than others.
        Double samples = point.sampleCount();
        return point.average() != null && samples != null && samples >= parallelism && samples % parallelism == 0;
    }

    private Long estimate(Datapoint point) {
        // Each task repeatedly reports its running total. Sum would count each reading again.
        return point == null ? null : Math.round(point.average() * parallelism);
    }
}
