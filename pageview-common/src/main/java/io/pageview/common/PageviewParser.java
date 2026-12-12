package io.pageview.common;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.StreamReadFeature;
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
            .build();

    private PageviewParser() {
    }

    public static Result parse(byte[] value) {
        if (value == null || value.length == 0) {
            return new Result(null, Rejection.MALFORMED_JSON);
        }
        JsonNode node;
        try (JsonParser parser = MAPPER.createParser(value)) {
            node = MAPPER.readTree(parser);
            if (node == null || parser.nextToken() != null) {
                // Empty input or trailing content after the object
                return new Result(null, Rejection.MALFORMED_JSON);
            }
        } catch (IOException e) {
            return new Result(null, Rejection.MALFORMED_JSON);
        }
        if (!node.isObject()) {
            return new Result(null, Rejection.MALFORMED_JSON);
        }
        JsonNode userId = node.get("user_id");
        JsonNode postcode = node.get("postcode");
        JsonNode webpage = node.get("webpage");
        JsonNode timestamp = node.get("timestamp");
        if (userId == null || !userId.isIntegralNumber() || !userId.canConvertToLong()
                || postcode == null || !postcode.isTextual()
                || webpage == null || !webpage.isTextual()
                || timestamp == null || !timestamp.isIntegralNumber() || !timestamp.canConvertToLong()) {
            return new Result(null, Rejection.INVALID_FIELDS);
        }
        String pc = postcode.textValue().strip();
        long ts = timestamp.longValue();
        if (pc.isEmpty() || pc.length() > MAX_POSTCODE_LENGTH || ts <= 0 || ts > MAX_EPOCH_SECONDS) {
            return new Result(null, Rejection.INVALID_FIELDS);
        }
        return new Result(new Pageview(userId.longValue(), pc, webpage.textValue(), ts), null);
    }
}
