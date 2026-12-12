package io.pageview.generator;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

/**
 * One logical visit. The id is created once; a duplicate is a second send of this same object, so it carries
 * the same id and identical bytes.
 */
public record Visit(UUID eventId, long userId, String postcode, String webpage, long timestampSeconds, byte[] value) {

    public static Visit of(UUID eventId, long userId, String postcode, String webpage, long timestampSeconds) {
        return new Visit(eventId, userId, postcode, webpage, timestampSeconds,
                json(userId, postcode, webpage, timestampSeconds).getBytes(StandardCharsets.UTF_8));
    }

    /** A different visit that happens to have exactly the same payload bytes. */
    public Visit withNewId(UUID newId) {
        return new Visit(newId, userId, postcode, webpage, timestampSeconds, value.clone());
    }

    /** Compact single-line JSON with exactly the four contract fields, in contract order. */
    static String json(long userId, String postcode, String webpage, long timestampSeconds) {
        return "{\"user_id\":" + userId
                + ",\"postcode\":\"" + escape(postcode)
                + "\",\"webpage\":\"" + escape(webpage)
                + "\",\"timestamp\":" + timestampSeconds + "}";
    }

    static String escape(String s) {
        StringBuilder b = new StringBuilder(s.length() + 8);
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> b.append("\\\"");
                case '\\' -> b.append("\\\\");
                default -> {
                    if (c < 0x20) {
                        b.append(String.format("\\u%04x", (int) c));
                    } else {
                        b.append(c);
                    }
                }
            }
        }
        return b.toString();
    }

    public String valueAsString() {
        return new String(value, StandardCharsets.UTF_8);
    }
}
