package io.pageview.common.stream;

import io.pageview.common.PageviewContract;
import io.pageview.common.Settings;

import java.time.Duration;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;

/** The generator and both readers select one transport from the same settings. */
public sealed interface StreamConfig {

    record Kafka(String bootstrapServers, String topic, String groupOverride, Map<String, String> properties)
            implements StreamConfig {
    }

    record Kinesis(String streamArn, String region, String endpoint, Duration emptyReadInterval, int getRecordsMax)
            implements StreamConfig {

        private static final Pattern STREAM_ARN = Pattern.compile(
                "arn:aws:kinesis:([a-z]{2}(?:-[a-z]+)+-\\d):\\d{12}:stream/[A-Za-z0-9_.-]{1,128}");

        private static Kinesis from(Settings settings) {
            String arn = settings.require("KINESIS_STREAM_ARN");
            var match = STREAM_ARN.matcher(arn);
            if (!match.matches()) {
                throw new IllegalArgumentException("KINESIS_STREAM_ARN is not a Kinesis stream ARN");
            }
            String region = match.group(1);
            String endpoint = settings.get("KINESIS_ENDPOINT", null);
            if (endpoint == null && !"eu-west-1".equals(region)) {
                throw new IllegalArgumentException("KINESIS_STREAM_ARN must be in eu-west-1");
            }
            if (!settings.get("AWS_REGION", region).equals(region)) {
                throw new IllegalArgumentException("AWS_REGION does not match the stream region " + region);
            }
            long interval = settings.getLong("KINESIS_EMPTY_READ_INTERVAL_MS", 1000);
            int max = settings.getInt("KINESIS_GET_RECORDS_MAX", 10_000);
            if (interval < 200 || interval > 60_000) {
                throw new IllegalArgumentException("KINESIS_EMPTY_READ_INTERVAL_MS must be 200..60000");
            }
            if (max < 1 || max > 10_000) {
                throw new IllegalArgumentException("KINESIS_GET_RECORDS_MAX must be 1..10000");
            }
            return new Kinesis(arn, region, endpoint, Duration.ofMillis(interval), max);
        }
    }

    static StreamConfig from(Settings settings) {
        String backend = settings.require("STREAM_BACKEND").toLowerCase(Locale.ROOT);
        return switch (backend) {
            case "kafka" -> {
                rejectMixedSettings(settings, "KINESIS_STREAM_ARN", "KINESIS_ENDPOINT",
                        "KINESIS_EMPTY_READ_INTERVAL_MS", "KINESIS_GET_RECORDS_MAX");
                yield new Kafka(settings.require("KAFKA_BOOTSTRAP_SERVERS"),
                        settings.get("KAFKA_TOPIC", PageviewContract.TOPIC),
                        settings.get("KAFKA_GROUP_ID", null),
                        Map.copyOf(settings.withPrefix("KAFKA_PROPERTY")));
            }
            case "kinesis" -> {
                rejectMixedSettings(settings, "KAFKA_BOOTSTRAP_SERVERS", "KAFKA_TOPIC", "KAFKA_GROUP_ID");
                if (!settings.withPrefix("KAFKA_PROPERTY").isEmpty()) {
                    throw new IllegalArgumentException("KAFKA_PROPERTY_* cannot be used with Kinesis");
                }
                yield Kinesis.from(settings);
            }
            default -> throw new IllegalArgumentException("Unsupported STREAM_BACKEND '" + backend + "'. Use kafka or kinesis.");
        };
    }

    private static void rejectMixedSettings(Settings settings, String... incompatible) {
        for (String key : incompatible) {
            if (settings.get(key, null) != null) {
                throw new IllegalArgumentException("STREAM_BACKEND conflicts with " + key);
            }
        }
    }
}
