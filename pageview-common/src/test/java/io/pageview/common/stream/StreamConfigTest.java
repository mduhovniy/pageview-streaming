package io.pageview.common.stream;

import io.pageview.common.Settings;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StreamConfigTest {

    static final String ARN = "arn:aws:kinesis:eu-west-1:123456789012:stream/pageviews-run1";

    private static StreamConfig source(Map<String, String> env) {
        return StreamConfig.from(Settings.of(env), StreamConfig.Role.SOURCE, "raw-v1");
    }

    @Test
    void backendIsRequiredAndMustBeKnown() {
        assertThatThrownBy(() -> source(Map.of("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")))
                .hasMessageContaining("STREAM_BACKEND");
        assertThatThrownBy(() -> source(Map.of("STREAM_BACKEND", "msk")))
                .hasMessageContaining("Unsupported STREAM_BACKEND");
    }

    @Test
    void kafkaProfile() {
        StreamConfig c = source(Map.of("STREAM_BACKEND", "kafka", "KAFKA_BOOTSTRAP_SERVERS", "kafka:9092",
                "KAFKA_PROPERTY_SECURITY_PROTOCOL", "PLAINTEXT"));
        assertThat(c.backend()).isEqualTo(StreamBackend.KAFKA);
        assertThat(c.kafkaTopic()).isEqualTo("pageviews");
        assertThat(c.kafkaGroupId()).isEqualTo("raw-v1");
        assertThat(c.kafkaProperties()).containsEntry("security.protocol", "PLAINTEXT");
        assertThatThrownBy(() -> source(Map.of("STREAM_BACKEND", "kafka"))).hasMessageContaining("KAFKA_BOOTSTRAP_SERVERS");
    }

    @Test
    void kinesisProfile() {
        StreamConfig c = source(Map.of("STREAM_BACKEND", "kinesis", "KINESIS_STREAM_ARN", ARN, "AWS_REGION", "eu-west-1"));
        assertThat(c.kinesisRegion()).isEqualTo("eu-west-1");
        assertThat(c.kinesisStreamName()).isEqualTo("pageviews-run1");
        assertThat(c.kinesisEndpoint()).isNull();
        assertThat(c.kinesisEmptyReadInterval()).isEqualTo(Duration.ofSeconds(1));
        assertThat(c.describe()).doesNotContain("123456789012");
    }

    @Test
    void mixedSettingsFailFast() {
        Map<String, String> env = new HashMap<>(Map.of("STREAM_BACKEND", "kinesis", "KINESIS_STREAM_ARN", ARN,
                "KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"));
        assertThatThrownBy(() -> source(env)).hasMessageContaining("conflicts").hasMessageContaining("KAFKA_BOOTSTRAP_SERVERS");
        assertThatThrownBy(() -> source(Map.of("STREAM_BACKEND", "kafka", "KAFKA_BOOTSTRAP_SERVERS", "k:9092",
                "KINESIS_STREAM_ARN", ARN))).hasMessageContaining("KINESIS_STREAM_ARN");
        assertThatThrownBy(() -> source(Map.of("STREAM_BACKEND", "kinesis", "KINESIS_STREAM_ARN", ARN,
                "KAFKA_PROPERTY_ACKS", "all"))).hasMessageContaining("KAFKA_PROPERTY_*");
    }

    @Test
    void awsProfileIsPinnedToIreland() {
        assertThatThrownBy(() -> source(Map.of("STREAM_BACKEND", "kinesis",
                "KINESIS_STREAM_ARN", "arn:aws:kinesis:eu-west-2:123456789012:stream/s")))
                .hasMessageContaining("eu-west-1");
        assertThatThrownBy(() -> source(Map.of("STREAM_BACKEND", "kinesis", "KINESIS_STREAM_ARN", ARN,
                "AWS_REGION", "us-east-1"))).hasMessageContaining("does not match");
        assertThatThrownBy(() -> source(Map.of("STREAM_BACKEND", "kinesis", "KINESIS_STREAM_ARN", "pageviews")))
                .hasMessageContaining("not a Kinesis stream ARN");
        // The local emulator may use any region, only with an explicit endpoint.
        StreamConfig local = source(Map.of("STREAM_BACKEND", "kinesis", "KINESIS_ENDPOINT", "http://localstack:4566",
                "KINESIS_STREAM_ARN", "arn:aws:kinesis:eu-west-2:000000000000:stream/pageviews", "AWS_REGION", "eu-west-2"));
        assertThat(local.kinesisEndpoint()).isEqualTo("http://localstack:4566");
    }

    @Test
    void readBudgetSettingsAreBounded() {
        assertThatThrownBy(() -> source(Map.of("STREAM_BACKEND", "kinesis", "KINESIS_STREAM_ARN", ARN,
                "KINESIS_EMPTY_READ_INTERVAL_MS", "50"))).hasMessageContaining("KINESIS_EMPTY_READ_INTERVAL_MS");
        assertThatThrownBy(() -> source(Map.of("STREAM_BACKEND", "kinesis", "KINESIS_STREAM_ARN", ARN,
                "KINESIS_GET_RECORDS_MAX", "20000"))).hasMessageContaining("KINESIS_GET_RECORDS_MAX");
    }
}
