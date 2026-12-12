package io.pageview.generator;

import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.function.Supplier;

/**
 * Seeded synthetic traffic. Payload choices are reproducible from the seed. Event ids are always fresh random
 * UUIDs so that rerunning the same seed is never mistaken for a resend by the jobs' duplicate state.
 */
public final class VisitFactory {

    static final List<String> POSTCODES = List.of(
            "SW19", "EC2", "EC1", "W1", "N1", "SE1", "E14", "NW3", "WC2", "SW1",
            "M1", "B1", "LS1", "G1", "EH1", "CF10", "BS1", "L1", "NE1", "OX1");

    static final List<String> PAGES = List.of(
            "www.website.com/index.html",
            "www.website.com/pricing.html",
            "www.website.com/docs/getting-started.html",
            "www.website.com/blog/streaming.html",
            "www.website.com/checkout.html",
            "www.website.com/contact.html");

    private final Random random;
    private final Supplier<UUID> ids;

    public VisitFactory(long seed) {
        this(seed, UUID::randomUUID);
    }

    VisitFactory(long seed, Supplier<UUID> ids) {
        this.random = new Random(seed);
        this.ids = ids;
    }

    public Visit next(long timestampSeconds) {
        // Skewed postcode popularity: a few dense areas get most traffic.
        int idx = (int) Math.floor(Math.pow(random.nextDouble(), 2.0) * POSTCODES.size());
        String postcode = POSTCODES.get(idx);
        String page = PAGES.get(random.nextInt(PAGES.size()));
        long userId = 1 + random.nextInt(50_000);
        return Visit.of(ids.get(), userId, postcode, page, timestampSeconds);
    }

    public UUID newId() {
        return ids.get();
    }

    public boolean chance(double percent) {
        return percent > 0 && random.nextDouble() * 100.0 < percent;
    }

    public double nextDouble() {
        return random.nextDouble();
    }

    public long nextFixtureUserId() {
        // A range the live mode never uses, so the verifier can find fixture rows in a shared raw hour.
        return 9_000_000L + random.nextInt(900_000);
    }
}
