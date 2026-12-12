package io.pageview.agg;

import io.pageview.common.PageviewContract;
import io.pageview.common.Settings;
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

/** Real Kafka broker plus Flink MiniCluster: the interview fixture end to end through the aggregation job. */
@Testcontainers
class AggregationKafkaIT {

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.3.2");

    @RegisterExtension
    static final MiniClusterExtension FLINK = new MiniClusterExtension(
            new MiniClusterResourceConfiguration.Builder().setNumberTaskManagers(1).setNumberSlotsPerTaskManager(2).build());

    @Test
    void publishesTheFixtureMinuteWithTwoRows() throws Exception {
        String topic = "pageviews-" + UUID.randomUUID();
        String store = "agg-it-" + UUID.randomUUID();
        KafkaFixture.createTopic(KAFKA.getBootstrapServers(), topic);
        KafkaFixture.produceInterviewFixture(KAFKA.getBootstrapServers(), topic);

        Settings s = Settings.of(Map.of(
                "KAFKA_BOOTSTRAP_SERVERS", KAFKA.getBootstrapServers(),
                "KAFKA_TOPIC", topic,
                "CHECKPOINT_INTERVAL_SECONDS", "1"));
        StreamExecutionEnvironment env = JobSetup.environment(s);
        PostcodeAggregationJob.build(PageviewSource.businessRecords(env, s, PageviewContract.AGG_GROUP), s,
                ObjectStoreSpec.of("memory://" + store));
        JobClient job = env.executeAsync("agg-it");
        try {
            String key = "agg/year=2026/day=12-12/hour=10/minute-04.ndjson";
            InMemoryObjectStore out = InMemoryObjectStore.named(store);
            long deadline = System.nanoTime() + Duration.ofSeconds(90).toNanos();
            while (out.get(key).isEmpty() && System.nanoTime() < deadline) {
                Thread.sleep(250);
            }
            assertThat(out.get(key)).as("minute object").isPresent();
            assertThat(new String(out.get(key).get().body(), StandardCharsets.UTF_8)).isEqualTo(
                    "{\"postcode\":\"EC2\",\"window_start\":\"2026-12-12T10:04:00Z\",\"pageviews\":1}\n"
                            + "{\"postcode\":\"SW19\",\"window_start\":\"2026-12-12T10:04:00Z\",\"pageviews\":3}\n");
            assertThat(out.list("agg/")).hasSize(1);
        } finally {
            job.cancel().get();
            InMemoryObjectStore.drop(store);
        }
    }
}
