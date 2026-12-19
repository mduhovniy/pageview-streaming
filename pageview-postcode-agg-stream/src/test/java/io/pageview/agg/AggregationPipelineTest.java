package io.pageview.agg;

import io.pageview.common.Settings;
import io.pageview.common.flink.Envelopes;
import io.pageview.common.flink.PageviewEnvelope;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.stream.Collectors;

import static io.pageview.common.flink.Envelopes.json;
import static io.pageview.common.flink.Envelopes.t;
import static org.assertj.core.api.Assertions.assertThat;

class AggregationPipelineTest {

    @TempDir
    java.nio.file.Path out;

    private void run(List<PageviewEnvelope> input, int parallelism) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(parallelism);
        env.enableCheckpointing(100);
        // As the job's source: keep countable visits, then the job's watermarks without idleness, since one
        // bounded input never goes quiet.
        var deliveries = env.fromData(input, TypeInformation.of(PageviewEnvelope.class)).setParallelism(1)
                .filter(e -> e.countable(60_000)).setParallelism(1)
                .assignTimestampsAndWatermarks(perRecord(PostcodeAggregationJob.watermarks(Duration.ofSeconds(5), Duration.ZERO)))
                .setParallelism(1);
        PostcodeAggregationJob.build(deliveries, Settings.of(Map.of()), new Path(out.toUri()));
        env.execute("agg-fixture");
    }

    /**
     * The job emits watermarks periodically. A bounded input passes before the first period, so emit after every
     * record instead to make lateness deterministic.
     */
    private static WatermarkStrategy<PageviewEnvelope> perRecord(WatermarkStrategy<PageviewEnvelope> job) {
        WatermarkStrategy<PageviewEnvelope> strategy = context -> {
            WatermarkGenerator<PageviewEnvelope> generator = job.createWatermarkGenerator(context);
            return new WatermarkGenerator<>() {
                @Override
                public void onEvent(PageviewEnvelope event, long timestamp, WatermarkOutput output) {
                    generator.onEvent(event, timestamp, output);
                    generator.onPeriodicEmit(output);
                }

                @Override
                public void onPeriodicEmit(WatermarkOutput output) {
                    generator.onPeriodicEmit(output);
                }
            };
        };
        return strategy.withTimestampAssigner(job.createTimestampAssigner(null)::extractTimestamp);
    }

    /** Minute prefix (for example {@code minute=04}) to the content of its only part. */
    private Map<String, String> minuteFiles() throws IOException {
        Map<String, List<String>> parts = new TreeMap<>();
        try (var files = Files.walk(out)) {
            for (var f : files.filter(Files::isRegularFile).toList()) {
                String rel = out.relativize(f).toString();
                assertThat(rel).matches("agg/date=\\d{4}-\\d{2}-\\d{2}/hour=\\d{2}/minute=\\d{2}/part-[^/]+\\.ndjson");
                parts.computeIfAbsent(f.getParent().getFileName().toString(), k -> new ArrayList<>()).add(Files.readString(f));
            }
        }
        assertThat(parts.values()).allSatisfy(contents -> assertThat(contents).hasSize(1));
        return parts.entrySet().stream().collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().get(0),
                (a, b) -> a, TreeMap::new));
    }

    /**
     * Four unique visits and one retry, then real next-minute visits close the minute. A fifth unique visit for the
     * closed minute is late: raw keeps it, live counts four.
     */
    @ParameterizedTest
    @EnumSource(Envelopes.Transport.class)
    void minuteClosesOnEventTimeAndLateVisitsStayOut(Envelopes.Transport transport) throws Exception {
        String first = UUID.randomUUID().toString();
        String payload = json(9_000_001, "SW19", t("2026-12-12T10:04:10Z") / 1000);
        run(List.of(
                transport.delivery(0, first, payload, t("2026-12-12T10:04:10Z")),
                transport.delivery(0, first, payload, t("2026-12-12T10:04:11Z")),                       // retry
                transport.delivery(1, UUID.randomUUID().toString(), payload, t("2026-12-12T10:04:12Z")), // distinct ID
                // Neither may advance time: a future-dated visit and a malformed payload.
                transport.delivery(2, UUID.randomUUID().toString(), json(1, "W1", t("2026-12-12T10:30:00Z") / 1000),
                        t("2026-12-12T10:04:50Z")),
                transport.delivery(2, UUID.randomUUID().toString(), "not json", t("2026-12-12T10:04:51Z")),
                transport.visit("EC2", "2026-12-12T10:04:57Z", "2026-12-12T10:04:57Z"),
                transport.visit("SW19", "2026-12-12T10:04:58Z", "2026-12-12T10:05:03Z"), // within grace
                transport.visit("N1", "2026-12-12T10:05:06Z", "2026-12-12T10:05:06Z"),   // closes 10:04
                transport.visit("SW19", "2026-12-12T10:04:59Z", "2026-12-12T10:05:07Z"), // late
                transport.visit("N1", "2026-12-12T10:05:30Z", "2026-12-12T10:05:30Z")), 1);

        assertThat(minuteFiles()).containsExactly(
                Map.entry("minute=04",
                        "{\"postcode\":\"EC2\",\"window_start\":\"2026-12-12T10:04:00Z\",\"pageviews\":1}\n"
                                + "{\"postcode\":\"SW19\",\"window_start\":\"2026-12-12T10:04:00Z\",\"pageviews\":3}\n"),
                Map.entry("minute=05",
                        "{\"postcode\":\"N1\",\"window_start\":\"2026-12-12T10:05:00Z\",\"pageviews\":2}\n"));
    }

    /** A hot postcode spreads over up to 64 buckets and three workers, then merges back into one row. */
    @Test
    void hotPostcodeMergesIntoOneRowPerMinute() throws Exception {
        List<PageviewEnvelope> input = new ArrayList<>();
        for (int i = 0; i < 900; i++) {
            input.add(Envelopes.visit(i % 10 == 0 ? "N1" : "EH4 3YE", "2026-12-12T10:04:30Z", "2026-12-12T10:04:30Z"));
        }
        run(input, 3);
        assertThat(minuteFiles()).containsExactly(Map.entry("minute=04",
                "{\"postcode\":\"EH4 3YE\",\"window_start\":\"2026-12-12T10:04:00Z\",\"pageviews\":810}\n"
                        + "{\"postcode\":\"N1\",\"window_start\":\"2026-12-12T10:04:00Z\",\"pageviews\":90}\n"));
    }

    @Test
    void negativeFutureSkewFailsAtStartup() {
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                PostcodeAggregationJob.countableVisits(Settings.of(Map.of("FUTURE_SKEW_SECONDS", "-1"))))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("FUTURE_SKEW_SECONDS");
    }
}
