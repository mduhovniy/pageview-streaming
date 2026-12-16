package io.pageview.common;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;

/**
 * A validated pageview. {@code timestamp} is epoch seconds, as in the source contract.
 */
@JsonPropertyOrder({"user_id", "postcode", "webpage", "timestamp"})
public record Pageview(@JsonProperty("user_id") long userId, String postcode, String webpage, long timestamp) {

    public long timestampMillis() {
        return timestamp * 1000L;
    }
}
