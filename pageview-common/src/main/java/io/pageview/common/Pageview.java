package io.pageview.common;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.json.JsonMapper;

import java.io.IOException;

/** The four payload fields. The event ID travels separately as the broker key. */
@JsonPropertyOrder({"user_id", "postcode", "webpage", "timestamp"})
public record Pageview(@JsonProperty("user_id") long userId, String postcode, String webpage, long timestamp) {
    private static final JsonMapper JSON = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();

    /** Invalid values still belong in the raw archive, without parsed fields. */
    public static Pageview parse(byte[] value) {
        try {
            var node = JSON.readTree(value);
            var user = node.path("user_id");
            var time = node.path("timestamp");
            String postcode = node.path("postcode").textValue();
            String page = node.path("webpage").textValue();
            if (!integer(user) || !integer(time) || postcode == null || page == null) {
                return null;
            }
            postcode = postcode.strip();
            // Require epoch seconds. A millisecond timestamp would advance the watermark by thousands of years.
            if (postcode.isEmpty() || postcode.length() > 16 || time.longValue() < 1 || time.longValue() > 9_999_999_999L) {
                return null;
            }
            return new Pageview(user.longValue(), postcode, page, time.longValue());
        } catch (IOException invalidJson) {
            return null;
        }
    }

    private static boolean integer(JsonNode field) {
        return field.isIntegralNumber() && field.canConvertToLong();
    }
}
