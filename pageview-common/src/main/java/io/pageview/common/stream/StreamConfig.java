package io.pageview.common.stream;

import io.pageview.common.PageviewContract;
import io.pageview.common.Settings;

import java.io.Serializable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The one validated transport configuration shared by the generator sink and both consumer sources. Compose
 * supplies environment variables and Managed Flink supplies runtime properties; {@link Settings} normalises both
 * into the same keys. Construction fails before any job is built when a setting is missing, belongs to the other
 * backend or is unsupported, so a mixed deployment never starts.
 *
 * <table>
 *   <caption>Settings</caption>
 *   <tr><th>Key</th><th>kafka</th><th>kinesis</th></tr>
 *   <tr><td>STREAM_BACKEND</td><td>kafka</td><td>kinesis</td></tr>
 *   <tr><td>KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC, KAFKA_GROUP_ID, KAFKA_PROPERTY_*</td><td>required/optional</td>
 *       <td>rejected</td></tr>
 *   <tr><td>KINESIS_STREAM_ARN</td><td>rejected</td><td>required, eu-west-1 unless KINESIS_ENDPOINT is set</td></tr>
 *   <tr><td>KINESIS_ENDPOINT</td><td>rejected</td><td>local emulator only, never set on AWS</td></tr>
 *   <tr><td>KINESIS_EMPTY_READ_INTERVAL_MS, KINESIS_GET_RECORDS_MAX</td><td>rejected</td><td>optional</td></tr>
 * </table>
 */
public record StreamConfig(
        StreamBackend backend,
        String kafkaBootstrap,
        String kafkaTopic,
        String kafkaGroupId,
        Map<String, String> kafkaProperties,
        String kinesisStreamArn,
        String kinesisRegion,
        String kinesisEndpoint,
        Duration kinesisEmptyReadInterval,
        int kinesisGetRecordsMax) implements Serializable {

    /** The only region the AWS profile may target. */
    public static final String AWS_REGION = "eu-west-1";

    private static final Pattern STREAM_ARN = Pattern.compile(
            "arn:aws:kinesis:([a-z]{2}(?:-[a-z]+)+-\\d):(\\d{12}):stream/([A-Za-z0-9_.-]{1,128})");

    public enum Role { SOURCE, SINK }

    /** Builds and validates the configuration for one job. {@code defaultGroup} applies to Kafka sources only. */
    public static StreamConfig from(Settings s, Role role, String defaultGroup) {
        StreamBackend backend = StreamBackend.parse(s.get("stream.backend", null));
        List<String> wrong = new ArrayList<>();
        switch (backend) {
            case KAFKA -> {
                for (String k : List.of("kinesis.stream.arn", "kinesis.endpoint", "kinesis.empty.read.interval.ms",
                        "kinesis.get.records.max")) {
                    if (s.get(k, null) != null) {
                        wrong.add(envName(k));
                    }
                }
                failOnWrong(backend, wrong);
                Map<String, String> props = new TreeMap<>(s.withPrefix("kafka.property"));
                String bootstrap = s.require("kafka.bootstrap.servers");
                String topic = s.get("kafka.topic", PageviewContract.TOPIC);
                String group = role == Role.SOURCE ? s.get("kafka.group.id", defaultGroup) : null;
                return new StreamConfig(backend, bootstrap, topic, group, Map.copyOf(props),
                        null, null, null, null, 0);
            }
            case KINESIS -> {
                for (String k : List.of("kafka.bootstrap.servers", "kafka.topic", "kafka.group.id")) {
                    if (s.get(k, null) != null) {
                        wrong.add(envName(k));
                    }
                }
                if (!s.withPrefix("kafka.property").isEmpty()) {
                    wrong.add("KAFKA_PROPERTY_*");
                }
                failOnWrong(backend, wrong);
                String arn = s.require("kinesis.stream.arn");
                Matcher m = STREAM_ARN.matcher(arn);
                if (!m.matches()) {
                    throw new IllegalArgumentException("KINESIS_STREAM_ARN is not a Kinesis stream ARN");
                }
                String region = m.group(1);
                String endpoint = s.get("kinesis.endpoint", null);
                if (endpoint == null && !AWS_REGION.equals(region)) {
                    throw new IllegalArgumentException("KINESIS_STREAM_ARN must be in " + AWS_REGION + ", not " + region);
                }
                String configuredRegion = s.get("aws.region", null);
                if (configuredRegion != null && !configuredRegion.equals(region)) {
                    throw new IllegalArgumentException("AWS_REGION " + configuredRegion
                            + " does not match the stream region " + region);
                }
                long emptyMs = s.getLong("kinesis.empty.read.interval.ms", 1000);
                int max = s.getInt("kinesis.get.records.max", 10_000);
                if (emptyMs < 200 || emptyMs > 60_000) {
                    throw new IllegalArgumentException("KINESIS_EMPTY_READ_INTERVAL_MS must be 200..60000");
                }
                if (max < 1 || max > 10_000) {
                    throw new IllegalArgumentException("KINESIS_GET_RECORDS_MAX must be 1..10000");
                }
                return new StreamConfig(backend, null, null, null, Map.of(), arn, region, endpoint,
                        Duration.ofMillis(emptyMs), max);
            }
            default -> throw new IllegalStateException("unreachable");
        }
    }

    /** Stream name from the ARN, used in position labels so the account id never appears in object metadata. */
    public String kinesisStreamName() {
        Matcher m = STREAM_ARN.matcher(kinesisStreamArn);
        if (!m.matches()) {
            throw new IllegalStateException("validated ARN no longer matches");
        }
        return m.group(3);
    }

    /** A short, non-secret description for logs. */
    public String describe() {
        return backend == StreamBackend.KAFKA
                ? "kafka topic=" + kafkaTopic + (kafkaGroupId == null ? "" : " group=" + kafkaGroupId)
                : "kinesis stream=" + kinesisStreamName() + " region=" + kinesisRegion
                + (kinesisEndpoint == null ? "" : " endpoint=emulator");
    }

    private static void failOnWrong(StreamBackend backend, List<String> wrong) {
        if (!wrong.isEmpty()) {
            throw new IllegalArgumentException("STREAM_BACKEND=" + backend.label()
                    + " conflicts with settings for the other backend: " + String.join(", ", wrong));
        }
    }

    private static String envName(String key) {
        return key.toUpperCase(java.util.Locale.ROOT).replace('.', '_');
    }
}
