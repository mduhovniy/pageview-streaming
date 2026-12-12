package io.pageview.common;

/**
 * A validated pageview. {@code timestamp} is epoch seconds, as in the source contract.
 */
public record Pageview(long userId, String postcode, String webpage, long timestamp) {

    public long timestampMillis() {
        return timestamp * 1000L;
    }
}
