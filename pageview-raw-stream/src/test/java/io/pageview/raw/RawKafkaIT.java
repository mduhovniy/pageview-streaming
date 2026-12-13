package io.pageview.raw;

import io.pageview.common.PageviewContract;
import io.pageview.common.Settings;
import io.pageview.common.flink.Envelopes;
import io.pageview.common.flink.JobSetup;
import io.pageview.common.flink.KafkaFixture;
import io.pageview.common.flink.PageviewSource;
import io.pageview.common.store.InMemoryObjectStore;
import io.pageview.common.store.ObjectStoreSpec;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Real Kafka broker plus Flink MiniCluster: the raw archive holds each unique visit once, byte for byte. */
@Testcontainers
class RawKafkaIT {

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.3.2");

    @RegisterExtension
    static final MiniClusterExtension FLINK = new MiniClusterExtension(
            new MiniClusterResourceConfiguration.Builder().setNumberTaskManagers(1).setNumberSlotsPerTaskManager(2).build());

    @Test
    void archivesUniqueVisitsVerbatimAndSkipsProgressAndDuplicates() throws Exception {
        String topic = "pageviews-" + UUID.randomUUID();
        String store = "raw-it-" + UUID.randomUUID();
        KafkaFixture.createTopic(KAFKA.getBootstrapServers(), topic);
        KafkaFixture.produceInterviewFixture(KAFKA.getBootstrapServers(), topic);

        Settings s = Settings.of(Map.of(
                "STREAM_BACKEND", "kafka", "KAFKA_BOOTSTRAP_SERVERS", KAFKA.getBootstrapServers(),
                "KAFKA_TOPIC", topic,
                "RAW_REFRESH_SECONDS", "1",
                "CHECKPOINT_INTERVAL_SECONDS", "1"));
        StreamExecutionEnvironment env = JobSetup.environment(s);
        RawPageviewJob.build(PageviewSource.businessRecords(env, io.pageview.common.stream.StreamConfig.from(s, io.pageview.common.stream.StreamConfig.Role.SOURCE, PageviewContract.RAW_GROUP)), s,
                ObjectStoreSpec.of("memory://" + store));
        JobClient job = env.executeAsync("raw-it");
        String ab = Envelopes.json(9_000_001, "SW19", Envelopes.t("2026-12-12T10:04:42Z") / 1000);
        String expected = ab + "\n" + ab + "\n"
                + Envelopes.json(9_000_002, "EC2", Envelopes.t("2026-12-12T10:04:57Z") / 1000) + "\n"
                + Envelopes.json(9_000_003, "SW19", Envelopes.t("2026-12-12T10:04:58Z") / 1000) + "\n"
                + Envelopes.json(9_000_004, "SW19", Envelopes.t("2026-12-12T10:04:59Z") / 1000) + "\n"
                + "not json\n";
        try {
            String key = "raw/year=2026/day=12-12/hour-10.ndjson";
            InMemoryObjectStore out = InMemoryObjectStore.named(store);
            long deadline = System.nanoTime() + Duration.ofSeconds(90).toNanos();
            while (System.nanoTime() < deadline
                    && !out.get(key).map(o -> new String(o.body(), StandardCharsets.UTF_8)).orElse("").equals(expected)) {
                Thread.sleep(250);
            }
            assertThat(out.get(key)).isPresent();
            assertThat(new String(out.get(key).get().body(), StandardCharsets.UTF_8)).isEqualTo(expected);
        } finally {
            job.cancel().get();
            InMemoryObjectStore.drop(store);
        }
    }
}
