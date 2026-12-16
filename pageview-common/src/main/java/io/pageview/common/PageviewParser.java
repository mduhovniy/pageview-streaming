package io.pageview.common;

import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;

import java.io.IOException;

/**
 * Parses and validates the four-field JSON contract. Never throws on bad input; returns a reason code instead.
 */
public final class PageviewParser {

    /** Why a value was rejected from counting. Used as a metric name suffix, so keep it low-cardinality. */
    public enum Rejection {
        MALFORMED_JSON("invalid_json"),
        INVALID_FIELDS("invalid_fields");

        public final String metricSuffix;

        Rejection(String metricSuffix) {
            this.metricSuffix = metricSuffix;
        }
    }

    public record Result(Pageview pageview, Rejection rejection) {
        public boolean valid() {
            return pageview != null;
        }
    }

    /** Largest plausible epoch-seconds value (year 2286). Larger values are almost certainly milliseconds. */
    static final long MAX_EPOCH_SECONDS = 9_999_999_999L;
    static final int MAX_POSTCODE_LENGTH = 16;

    private static final ObjectMapper MAPPER = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();

    private PageviewParser() {
    }

    public static Result parse(byte[] value) {
        if (value == null || value.length == 0) {
            return new Result(null, Rejection.MALFORMED_JSON);
        }
        JsonNode node;
        try {
            node = MAPPER.readTree(value);
        } catch (IOException e) {
            return new Result(null, Rejection.MALFORMED_JSON);
        }
        if (!node.isObject()) {
            return new Result(null, Rejection.MALFORMED_JSON);
        }
        JsonNode userId = node.path("user_id");
        JsonNode timestamp = node.path("timestamp");
        String postcode = node.path("postcode").textValue();
        String webpage = node.path("webpage").textValue();
        if (!isInteger(userId) || !isInteger(timestamp) || postcode == null || webpage == null) {
            return new Result(null, Rejection.INVALID_FIELDS);
        }
        postcode = postcode.strip();
        long seconds = timestamp.longValue();
        if (postcode.isEmpty() || postcode.length() > MAX_POSTCODE_LENGTH || seconds <= 0 || seconds > MAX_EPOCH_SECONDS) {
            return new Result(null, Rejection.INVALID_FIELDS);
        }
        return new Result(new Pageview(userId.longValue(), postcode, webpage, seconds), null);
    }

    private static boolean isInteger(JsonNode value) {
        return value.isIntegralNumber() && value.canConvertToLong();
    }
}
