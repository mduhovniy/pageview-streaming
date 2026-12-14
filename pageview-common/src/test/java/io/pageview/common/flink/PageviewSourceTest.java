package io.pageview.common.flink;

import io.pageview.common.Settings;
import io.pageview.common.stream.StreamConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class PageviewSourceTest {
    @Test
    void kinesisSourceProvidesEnvelopeTypeToTheProgressFilter() throws Exception {
        var config = StreamConfig.from(Settings.of(Map.of(
                "STREAM_BACKEND", "kinesis",
                "KINESIS_STREAM_ARN", "arn:aws:kinesis:eu-west-1:123456789012:stream/pageviews",
                "AWS_REGION", "eu-west-1")), StreamConfig.Role.SOURCE, "raw-v1");
        try (var env = StreamExecutionEnvironment.getExecutionEnvironment()) {
            var records = PageviewSource.businessRecords(env, config);
            assertThat(records.getType()).isEqualTo(new KinesisEnvelopeDeserializer().getProducedType());
        }
    }
}
