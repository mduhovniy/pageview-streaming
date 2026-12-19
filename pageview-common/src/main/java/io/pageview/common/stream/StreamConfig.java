package io.pageview.common.stream;

import io.pageview.common.Settings;

import java.util.Locale;

/** Both readers and the generator use the same transport. */
public sealed interface StreamConfig {
    record Kafka(String bootstrapServers, String topic) implements StreamConfig {}
    record Kinesis(String streamArn, String region) implements StreamConfig {}

    static StreamConfig from(Settings settings) {
        return switch (settings.require("STREAM_BACKEND").toLowerCase(Locale.ROOT)) {
            case "kafka" -> new Kafka(settings.require("KAFKA_BOOTSTRAP_SERVERS"),
                    settings.get("KAFKA_TOPIC", "pageviews"));
            case "kinesis" -> {
                String arn = settings.require("KINESIS_STREAM_ARN");
                String region = settings.get("AWS_REGION", "eu-west-1");
                if (!region.equals("eu-west-1") || !arn.matches("arn:aws:kinesis:eu-west-1:\\d{12}:stream/[\\w.-]{1,128}")) {
                    throw new IllegalArgumentException("Use a Kinesis stream in eu-west-1");
                }
                yield new Kinesis(arn, region);
            }
            default -> throw new IllegalArgumentException("STREAM_BACKEND must be kafka or kinesis");
        };
    }
}
