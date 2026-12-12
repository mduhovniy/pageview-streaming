package io.pageview.agg;

import io.pageview.common.Settings;
import io.pageview.common.flink.KafkaEnvelope;
import io.pageview.common.flink.PageviewSource;
import io.pageview.common.flink.ProgressFilter;
import io.pageview.common.store.InMemoryObjectStore;
import io.pageview.common.store.ObjectStoreSpec;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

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
    void interviewFixtureProducesOneMinuteObjectWithTwoRows() throws Exception {
        String a = UUID.randomUUID().toString();
        String ab = json(9_000_001, "SW19", t("2026-12-12T10:04:42Z") / 1000);
        List<KafkaEnvelope> in = new ArrayList<>();
        long o = 0;
        in.add(visit(o++, a, ab, t("2026-12-12T10:04:42Z")));                                    // A
        in.add(visit(o++, a, ab, t("2026-12-12T10:04:43Z")));                                    // A again
        in.add(visit(o++, UUID.randomUUID().toString(), ab, t("2026-12-12T10:04:44Z")));         // B
        in.add(progress(o++, t("2026-12-12T10:04:50Z")));
        in.add(visit(o++, UUID.randomUUID().toString(),
                json(9_000_002, "EC2", t("2026-12-12T10:04:57Z") / 1000), t("2026-12-12T10:04:57Z")));  // C
        in.add(visit(o++, UUID.randomUUID().toString(),
                json(9_000_003, "SW19", t("2026-12-12T10:04:58Z") / 1000), t("2026-12-12T10:05:03Z"))); // D
        in.add(visit(o++, UUID.randomUUID().toString(),
                json(9_000_004, "SW19", t("2026-12-12T10:04:59Z") / 1000), t("2026-12-12T10:05:07Z"))); // E late
        in.add(visit(o++, UUID.randomUUID().toString(), "not json", t("2026-12-12T10:05:08Z")));       // invalid
        in.add(progress(o++, t("2026-12-12T10:05:10Z")));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        DataStream<KafkaEnvelope> source = env.fromData(in, TypeInformation.of(KafkaEnvelope.class))
                .assignTimestampsAndWatermarks(PageviewSource.brokerTimeWatermarks())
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
