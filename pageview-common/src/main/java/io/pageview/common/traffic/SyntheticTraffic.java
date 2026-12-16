package io.pageview.common.traffic;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.pageview.common.Pageview;

import java.io.UncheckedIOException;
import java.util.List;
import java.util.SplittableRandom;
import java.util.UUID;

/**
 * Deterministic synthetic visits. Every choice for visit number {@code index} depends only on the seed, the run
 * salt and the index, so a replay of the same index after a restore yields the same id, postcode, page, user and
 * anomaly flags. The salt is chosen once per run and kept in state, so a fresh run never reuses ids of an earlier one.
 */
public final class SyntheticTraffic {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final List<String> PAGES = List.of(
            "www.website.com/index.html",
            "www.website.com/pricing.html",
            "www.website.com/docs/getting-started.html",
            "www.website.com/blog/streaming.html",
            "www.website.com/products.html",
            "www.website.com/contact.html");

    /** One planned visit before any delay or duplicate is applied. */
    public record Planned(UUID eventId, long userId, String postcode, String webpage, boolean late, boolean duplicate) {

        /** Compact single-line JSON with exactly the four contract fields, in contract order. */
        public byte[] value(long timestampSeconds) {
            try {
                return JSON.writeValueAsBytes(new Pageview(userId, postcode, webpage, timestampSeconds));
            } catch (JsonProcessingException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    private final TrafficConfig config;

    public SyntheticTraffic(TrafficConfig config) {
        this.config = config;
    }

    public Planned plan(long salt, long index) {
        SplittableRandom r = new SplittableRandom(mix(config.seed(), index));
        String postcode = PostcodeCatalogue.skewedPostcode(r.nextDouble());
        String page = PAGES.get(r.nextInt(PAGES.size()));
        long userId = 1 + r.nextInt(50_000);
        // Independent draws for the two anomalies.
        boolean late = r.nextDouble() * 100.0 < config.latePercent();
        boolean duplicate = r.nextDouble() * 100.0 < config.duplicatePercent();
        return new Planned(eventId(salt, index), userId, postcode, page, late, duplicate);
    }

    /** Reproducible startup visits use negative indexes, separate from the continuous sequence. */
    public Planned probeVisit(long minuteMillis, int ordinal) {
        return plan(minuteMillis, -ordinal);
    }

    /** A version-4 shaped UUID derived from the run salt and the index. */
    private static UUID eventId(long salt, long index) {
        long msb = mix(salt, index);
        long lsb = mix(salt ^ 0x5DEECE66DL, ~index);
        msb = (msb & ~0xF000L) | 0x4000L;
        lsb = (lsb & 0x3FFFFFFFFFFFFFFFL) | 0x8000000000000000L;
        return new UUID(msb, lsb);
    }

    /** SplitMix64 finaliser over two inputs. */
    private static long mix(long a, long b) {
        long z = a * 0x9E3779B97F4A7C15L + b;
        z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
        z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
        return z ^ (z >>> 31);
    }
}
