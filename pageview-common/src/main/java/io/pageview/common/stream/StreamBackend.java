package io.pageview.common.stream;

import java.util.Locale;

/** The transport selected once per deployment: Kafka for Compose, Kinesis for the AWS profile. */
public enum StreamBackend {
    KAFKA,
    KINESIS;

    public static StreamBackend parse(String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing required setting stream.backend (env STREAM_BACKEND): kafka or kinesis");
        }
        try {
            return valueOf(value.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Unsupported STREAM_BACKEND '" + value + "': use kafka or kinesis");
        }
    }

    public String label() {
        return name().toLowerCase(Locale.ROOT);
    }
}
