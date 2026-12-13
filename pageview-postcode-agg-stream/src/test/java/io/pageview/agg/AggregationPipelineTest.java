package io.pageview.agg;

import io.pageview.common.Settings;
import io.pageview.common.flink.PageviewEnvelope;
import io.pageview.common.flink.PageviewSource;
import io.pageview.common.flink.ProgressFilter;
import io.pageview.common.store.InMemoryObjectStore;
import io.pageview.common.store.ObjectStoreSpec;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import io.pageview.common.flink.Envelopes;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static io.pageview.common.flink.Envelopes.json;
import static io.pageview.common.flink.Envelopes.progress;
import static io.pageview.common.flink.Envelopes.t;
import static io.pageview.common.flink.Envelopes.visit;
import static org.assertj.core.api.Assertions.assertThat;

/** The interview fixture through the full aggregation graph on a local Flink environment. */
class AggregationPipelineTest {

    private final String store = "agg-" + UUID.randomUUID();

    @AfterEach
    void drop() {
        InMemoryObjectStore.drop(store);
    }

    @Test
    void firstRecordAfterCutoffCannotEnterOrCreateAWindowEvenWithoutPeriodicWatermarks() throws Exception {
        long m = t("2026-12-13T06:01:00Z");
        var input = List.of(
                visit(0, "EC2", "2026-12-13T06:01:01Z", "2026-12-13T06:01:50Z"),
                visit(1, "SW19", "2026-12-13T06:01:58Z", "2026-12-13T06:02:04.999Z"),
                visit(2, "SW19", "2026-12-13T06:01:57Z", "2026-12-13T06:02:05.156Z"),
                visit(3, "EC2", "2026-12-13T06:01:59Z", "2026-12-13T06:02:05.157Z"),
                visit(4, "W1", "2026-12-13T06:02:00Z", "2026-12-13T06:02:05.200Z"),
                visit(5, "W1", "2026-12-13T06:03:59Z", "2026-12-13T06:04:05Z"));
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.getConfig().setAutoWatermarkInterval(0);
        PostcodeAggregationJob.build(env.fromData(input, TypeInformation.of(PageviewEnvelope.class)),
                Settings.of(Map.of()), ObjectStoreSpec.of("memory://" + store));
        env.execute("cutoff-burst");

        var objects = InMemoryObjectStore.named(store);
        String first = "agg/year=2026/day=12-13/hour=06/minute-01.ndjson";
        String second = "agg/year=2026/day=12-13/hour=06/minute-02.ndjson";
        assertThat(objects.list("agg/")).containsExactly(first, second);
        assertThat(objects.get(first).orElseThrow().body()).isEqualTo(MinutePublisher.render(
                new MinuteResult(m, m + 65_000, new String[]{"EC2", "SW19"}, new long[]{1, 1})));
        assertThat(objects.get(second).orElseThrow().body()).isEqualTo(MinutePublisher.render(
                new MinuteResult(m + 60_000, m + 125_000, new String[]{"W1"}, new long[]{1})));
    }

    /** The same fixture through both adapters gives byte-identical output. */
    @ParameterizedTest
    @EnumSource(Envelopes.Transport.class)
    void interviewFixtureProducesOneMinuteObjectWithTwoRows(Envelopes.Transport transport) throws Exception {
        String a = UUID.randomUUID().toString();
        String ab = json(9_000_001, "SW19", t("2026-12-12T10:04:42Z") / 1000);
        List<PageviewEnvelope> in = new ArrayList<>();
        long o = 0;
        in.add(transport.visit(o++, a, ab, t("2026-12-12T10:04:42Z")));                                    // A
        in.add(transport.visit(o++, a, ab, t("2026-12-12T10:04:43Z")));                                    // A again
        in.add(transport.visit(o++, UUID.randomUUID().toString(), ab, t("2026-12-12T10:04:44Z")));         // B
        in.add(transport.progress(o++, t("2026-12-12T10:04:50Z")));
        in.add(transport.visit(o++, UUID.randomUUID().toString(),
                json(9_000_002, "EC2", t("2026-12-12T10:04:57Z") / 1000), t("2026-12-12T10:04:57Z")));  // C
        in.add(transport.visit(o++, UUID.randomUUID().toString(),
                json(9_000_003, "SW19", t("2026-12-12T10:04:58Z") / 1000), t("2026-12-12T10:05:03Z"))); // D
        in.add(transport.visit(o++, UUID.randomUUID().toString(),
                json(9_000_004, "SW19", t("2026-12-12T10:04:59Z") / 1000), t("2026-12-12T10:05:07Z"))); // E late
        in.add(transport.visit(o++, UUID.randomUUID().toString(), "not json", t("2026-12-12T10:05:08Z")));       // invalid
        in.add(transport.progress(o++, t("2026-12-12T10:05:10Z")));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        DataStream<PageviewEnvelope> source = env.fromData(in, TypeInformation.of(PageviewEnvelope.class))
                .assignTimestampsAndWatermarks(PageviewSource.arrivalTimeWatermarks())
                .filter(new ProgressFilter());
        PostcodeAggregationJob.build(source, Settings.of(Map.of()), ObjectStoreSpec.of("memory://" + store));
        env.execute("agg-fixture");

        InMemoryObjectStore s = InMemoryObjectStore.named(store);
        assertThat(s.list("agg/")).containsExactly("agg/year=2026/day=12-12/hour=10/minute-04.ndjson");
        assertThat(new String(s.get("agg/year=2026/day=12-12/hour=10/minute-04.ndjson").orElseThrow().body(),
                StandardCharsets.UTF_8)).isEqualTo(
                "{\"postcode\":\"EC2\",\"window_start\":\"2026-12-12T10:04:00Z\",\"pageviews\":1}\n"
                        + "{\"postcode\":\"SW19\",\"window_start\":\"2026-12-12T10:04:00Z\",\"pageviews\":3}\n");
    }
}
