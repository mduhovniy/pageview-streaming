package io.pageview.generator;

import io.pageview.common.traffic.SyntheticTraffic;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

/**
 * One logical visit. The id is created once; a duplicate is a second send of this same object, so it carries
 * the same id and identical bytes.
 */
public record Visit(UUID eventId, long userId, String postcode, long timestampSeconds, byte[] value) {

    public static Visit of(UUID eventId, long userId, String postcode, String webpage, long timestampSeconds) {
        return new Visit(eventId, userId, postcode, timestampSeconds,
                SyntheticTraffic.json(userId, postcode, webpage, timestampSeconds).getBytes(StandardCharsets.UTF_8));
    }

    /** A different visit that happens to have exactly the same payload bytes. */
    public Visit withNewId(UUID newId) {
        return new Visit(newId, userId, postcode, timestampSeconds, value.clone());
    }

    public String valueAsString() {
        return new String(value, StandardCharsets.UTF_8);
    }
}
