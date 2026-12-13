package io.pageview.common.stream;

import java.io.Serializable;
import java.math.BigInteger;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * A position inside one ordered stream: a Kafka partition or a Kinesis shard. Sequences are non-negative decimal
 * strings of any width. Kinesis sequence numbers exceed 64 bits, so they are never cast to {@code long} and never
 * compared as text. Positions from different streams are not comparable: {@link #compareTo} throws.
 */
public record SourcePosition(String stream, String sequence) implements Comparable<SourcePosition>, Serializable {

    private static final Pattern DECIMAL = Pattern.compile("0|[1-9][0-9]{0,127}");

    public SourcePosition {
        Objects.requireNonNull(stream, "stream");
        if (stream.isBlank()) {
            throw new IllegalArgumentException("stream must not be blank");
        }
        if (sequence == null || !DECIMAL.matcher(sequence).matches()) {
            throw new IllegalArgumentException("sequence must be a canonical non-negative decimal: " + sequence);
        }
    }

    public static SourcePosition kafka(String topic, int partition, long offset) {
        return new SourcePosition(kafkaStream(topic, partition), Long.toString(offset));
    }

    public static String kafkaStream(String topic, int partition) {
        return "kafka:" + topic + ":" + partition;
    }

    public static String kinesisStream(String streamName, String shardId) {
        return "kinesis:" + streamName + ":" + shardId;
    }

    public BigInteger numeric() {
        return new BigInteger(sequence);
    }

    public boolean sameStream(SourcePosition other) {
        return stream.equals(other.stream);
    }

    /** Numeric order within one stream. Comparing different streams is a programming or migration error. */
    @Override
    public int compareTo(SourcePosition other) {
        if (!sameStream(other)) {
            throw new CrossStreamException(stream, other.stream);
        }
        return numeric().compareTo(other.numeric());
    }

    public boolean isAfter(SourcePosition other) {
        return compareTo(other) > 0;
    }

    @Override
    public String toString() {
        return stream + "@" + sequence;
    }

    /** Raised when two positions from different streams, shards or backends would be compared. */
    public static final class CrossStreamException extends IllegalStateException {
        public CrossStreamException(String a, String b) {
            super("positions from different streams are not comparable: " + a + " vs " + b
                    + ". Switching transports or resharding needs clean state and a fresh output prefix.");
        }
    }
}
