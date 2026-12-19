package io.pageview.raw;

import io.pageview.common.Settings;
import io.pageview.common.flink.PageviewEnvelope;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static io.pageview.common.flink.Envelopes.delivery;
import static io.pageview.common.flink.Envelopes.json;
import static io.pageview.common.flink.Envelopes.t;
import static org.assertj.core.api.Assertions.assertThat;

class RawPipelineTest {

    @TempDir
    java.nio.file.Path out;

    @Test
    void archivesUniqueOriginalsByEventHourAndPartitionAsZstdParquet() throws Exception {
        String retried = UUID.randomUUID().toString();
        String spaced = "{ \"user_id\": 7,\n  \"postcode\": \"EH4 3YE\", \"webpage\": \"w\", \"timestamp\": "
                + t("2026-12-16T11:59:30Z") / 1000 + " }";
        String late = json(8, "SW19", t("2026-12-16T11:59:59Z") / 1000);
        String onTime = json(9, "N1", t("2026-12-16T12:01:00Z") / 1000);
        List<PageviewEnvelope> input = List.of(
                delivery(0, retried, spaced, t("2026-12-16T11:59:31Z")),
                delivery(0, retried, spaced, t("2026-12-16T11:59:32Z")),            // retry
                delivery(1, UUID.randomUUID().toString(), late, t("2026-12-16T12:02:00Z")), // 11:59 visit at 12:02
                delivery(2, UUID.randomUUID().toString(), onTime, t("2026-12-16T12:01:01Z")),
                delivery(2, UUID.randomUUID().toString(), "not json", t("2026-12-16T12:01:02Z")),
                delivery(1, "not-a-uuid", onTime, t("2026-12-16T12:01:03Z")));

        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(3);
        env.enableCheckpointing(100);
        RawPageviewJob.build(env.fromData(input, TypeInformation.of(PageviewEnvelope.class)),
                Settings.of(Map.of()), new Path(out.toUri()));
        env.execute("raw-fixture");

        List<String> parts = new ArrayList<>();
        try (var files = Files.walk(out)) {
            files.filter(Files::isRegularFile).forEach(f -> parts.add(out.relativize(f).toString()));
        }
        assertThat(parts).allSatisfy(p -> assertThat(p).matches(".*/part-[^/]+\\.parquet"));
        assertThat(parts).extracting(p -> p.substring(0, p.lastIndexOf('/'))).containsExactlyInAnyOrder(
                "raw/date=2026-12-16/hour=11/partition=kafka-0",
                "raw/date=2026-12-16/hour=11/partition=kafka-1",
                "raw/date=2026-12-16/hour=12/partition=kafka-2",
                "raw/invalid/date=2026-12-16/hour=12/partition=kafka-1",
                "raw/invalid/date=2026-12-16/hour=12/partition=kafka-2");

        try (var db = DriverManager.getConnection("jdbc:duckdb:"); var sql = db.createStatement()) {
            String glob = out.toAbsolutePath() + "/raw/date=*/**/*.parquet";
            try (var r = sql.executeQuery("SELECT original, postcode, \"timestamp\" FROM read_parquet('" + glob
                    + "', hive_partitioning = false) ORDER BY \"timestamp\"")) {
                List<String> originals = new ArrayList<>();
                while (r.next()) {
                    originals.add(new String(r.getBytes(1), StandardCharsets.UTF_8));
                }
                assertThat(originals).containsExactly(spaced, late, onTime);
            }
            try (var r = sql.executeQuery("SELECT count(*), count(postcode), count(\"timestamp\") FROM read_parquet('"
                    + out.toAbsolutePath() + "/raw/invalid/**/*.parquet')")) {
                r.next();
                assertThat(List.of(r.getLong(1), r.getLong(2), r.getLong(3))).containsExactly(2L, 1L, 1L);
            }
            try (var r = sql.executeQuery("SELECT DISTINCT compression FROM parquet_metadata('" + glob + "')")) {
                r.next();
                assertThat(r.getString(1)).isEqualToIgnoringCase("ZSTD");
            }
        }
    }
}
