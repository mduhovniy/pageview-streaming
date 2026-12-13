package io.pageview.agg;

import io.pageview.common.PageviewContract;
import io.pageview.common.Settings;
import io.pageview.common.flink.JobSetup;
import io.pageview.common.flink.KafkaFixture;
import io.pageview.common.flink.PageviewSource;
import io.pageview.common.store.InMemoryObjectStore;
import io.pageview.common.store.ObjectStoreSpec;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.StateRecoveryOptions;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static io.pageview.common.flink.Envelopes.json;
import static io.pageview.common.flink.Envelopes.t;
import static org.assertj.core.api.Assertions.assertThat;

/** Real Kafka broker plus Flink MiniCluster: the interview fixture end to end through the aggregation job. */
@Testcontainers
class AggregationKafkaIT {

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.3.2");

    @RegisterExtension
    static final MiniClusterExtension FLINK = new MiniClusterExtension(
            new MiniClusterResourceConfiguration.Builder().setNumberTaskManagers(1).setNumberSlotsPerTaskManager(2).build());

    private JobClient start(String topic, String store, String grace, String restore) throws Exception {
        Settings s = Settings.of(Map.of(
                "STREAM_BACKEND", "kafka", "KAFKA_BOOTSTRAP_SERVERS", KAFKA.getBootstrapServers(),
                "KAFKA_TOPIC", topic,
                "GRACE_SECONDS", grace,
                "CHECKPOINT_INTERVAL_SECONDS", "1"));
        StreamExecutionEnvironment env = JobSetup.environment(s);
        if (restore != null) {
            env.configure(new Configuration().set(StateRecoveryOptions.SAVEPOINT_PATH, restore));
        }
        PostcodeAggregationJob.build(PageviewSource.businessRecords(env, io.pageview.common.stream.StreamConfig.from(s, io.pageview.common.stream.StreamConfig.Role.SOURCE, PageviewContract.AGG_GROUP)), s,
                ObjectStoreSpec.of("memory://" + store));
        return env.executeAsync("agg-it");
    }

    private String awaitMinute(InMemoryObjectStore out, String key) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (out.get(key).isEmpty() && System.nanoTime() < deadline) {
            Thread.sleep(100);
        }
        assertThat(out.get(key)).as(key).isPresent();
        return new String(out.get(key).orElseThrow().body(), StandardCharsets.UTF_8);
    }

    @Test
    void publishesTheFixtureMinuteWithTwoRows() throws Exception {
        String topic = "pageviews-" + UUID.randomUUID();
        String store = "agg-it-" + UUID.randomUUID();
        KafkaFixture.createTopic(KAFKA.getBootstrapServers(), topic);
        KafkaFixture.produceInterviewFixture(KAFKA.getBootstrapServers(), topic);
        JobClient job = start(topic, store, "5", null);
        try {
            String key = "agg/year=2026/day=12-12/hour=10/minute-04.ndjson";
            InMemoryObjectStore out = InMemoryObjectStore.named(store);
            assertThat(awaitMinute(out, key)).isEqualTo(
                    "{\"postcode\":\"EC2\",\"window_start\":\"2026-12-12T10:04:00Z\",\"pageviews\":1}\n"
                            + "{\"postcode\":\"SW19\",\"window_start\":\"2026-12-12T10:04:00Z\",\"pageviews\":3}\n");
            assertThat(out.list("agg/")).hasSize(1);
        } finally {
            job.cancel().get();
            InMemoryObjectStore.drop(store);
        }
    }

    @Test
    void progressAloneClosesRestoredWindowEvenAfterGraceChanges(@TempDir Path dir) throws Exception {
        String topic = "pageviews-" + UUID.randomUUID();
        String store = "agg-it-" + UUID.randomUUID();
        String bootstrap = KAFKA.getBootstrapServers();
        KafkaFixture.createTopic(bootstrap, topic);
        try (var producer = KafkaFixture.producer(bootstrap)) {
            KafkaFixture.send(producer, topic, "2026-12-12T10:04:59Z", UUID.randomUUID().toString(),
                    json(1, "EC2", t("2026-12-12T10:04:59Z") / 1000));
            KafkaFixture.send(producer, topic, "2026-12-12T10:05:01Z", UUID.randomUUID().toString(),
                    json(2, "SW19", t("2026-12-12T10:05:00Z") / 1000));
            KafkaFixture.progress(producer, topic, "2026-12-12T10:05:05Z");
        }
        InMemoryObjectStore out = InMemoryObjectStore.named(store);
        JobClient job = start(topic, store, "5", null);
        try {
            // Seeing minute 04 proves that 05's visit is already buffered before the savepoint.
            assertThat(awaitMinute(out, "agg/year=2026/day=12-12/hour=10/minute-04.ndjson")).contains("EC2");
            assertThat(out.writeCount()).isOne();
            String saved = job.stopWithSavepoint(false, dir.toUri().toString(), SavepointFormatType.CANONICAL)
                    .get(45, TimeUnit.SECONDS);
            job = null;
            try (var producer = KafkaFixture.producer(bootstrap)) {
                KafkaFixture.progress(producer, topic, "2026-12-12T10:06:10Z");
            }
            job = start(topic, store, "10", saved);
            assertThat(awaitMinute(out, "agg/year=2026/day=12-12/hour=10/minute-05.ndjson")).isEqualTo(
                    "{\"postcode\":\"SW19\",\"window_start\":\"2026-12-12T10:05:00Z\",\"pageviews\":1}\n");
            assertThat(out.writeCount()).isEqualTo(2);
        } finally {
            if (job != null) {
                job.cancel().get();
            }
            InMemoryObjectStore.drop(store);
        }
    }
}
