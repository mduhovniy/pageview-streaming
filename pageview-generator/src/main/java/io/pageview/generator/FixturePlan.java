package io.pageview.generator;

import io.pageview.common.OutputLayout;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.UUID;

/**
 * The one-minute fixture, scheduled relative to a real UTC minute boundary M.
 *
 * <pre>
 * ID  Postcode  Event time  Send time   Designed outcome (grace 5 s)
 * A   SW19      M+42        M+42        count
 * A   SW19      M+42        M+43        duplicate (same id, same bytes)
 * B   SW19      M+42        M+44        count (identical payload, new id)
 * C   EC2       M+57        M+57        count
 * D   SW19      M+58        M+63        count within grace
 * E   SW19      M+59        M+67        late: raw only
 * </pre>
 *
 * Every send stays in the same intake hour: a minute at :59 is skipped.
 */
public record FixturePlan(long minuteStartMillis, long graceMillis, List<Delivery> deliveries) {

    public enum Outcome { COUNT, DUPLICATE, LATE }

    public record Delivery(String label, Visit visit, long sendAtMillis, Outcome designed) {
    }

    public static FixturePlan plan(long nowMillis, long graceMillis, long seed) {
        long m = OutputLayout.minuteStart(nowMillis) + OutputLayout.MINUTE_MS;
        // All six appends must fit in one raw intake hour.
        if (Math.floorMod(m / OutputLayout.MINUTE_MS, 60) == 59) {
            m += OutputLayout.MINUTE_MS;
        }
        long s = m / 1000L;
        var ids = new Random(seed);
        String page = "www.website.com/index.html";
        Visit a = Visit.of(UUID.randomUUID(), fixtureUser(ids), "SW19", page, s + 42);
        Visit b = a.withNewId(UUID.randomUUID());
        Visit c = Visit.of(UUID.randomUUID(), fixtureUser(ids), "EC2", page, s + 57);
        Visit d = Visit.of(UUID.randomUUID(), fixtureUser(ids), "SW19", page, s + 58);
        Visit e = Visit.of(UUID.randomUUID(), fixtureUser(ids), "SW19", page, s + 59);

        long cutoff = m + 60_000L + graceMillis;
        List<Delivery> list = new ArrayList<>();
        list.add(delivery("A", a, m + 42_000L, false, cutoff));
        list.add(delivery("A", a, m + 43_000L, true, cutoff));
        list.add(delivery("B", b, m + 44_000L, false, cutoff));
        list.add(delivery("C", c, m + 57_000L, false, cutoff));
        list.add(delivery("D", d, m + 63_000L, false, cutoff));
        list.add(delivery("E", e, m + 67_000L, false, cutoff));
        return new FixturePlan(m, graceMillis, List.copyOf(list));
    }

    private static Delivery delivery(String label, Visit v, long sendAt, boolean duplicate, long cutoff) {
        Outcome o = duplicate ? Outcome.DUPLICATE : (sendAt < cutoff ? Outcome.COUNT : Outcome.LATE);
        return new Delivery(label, v, sendAt, o);
    }

    public long cutoffMillis() {
        return minuteStartMillis + 60_000L + graceMillis;
    }

    private static long fixtureUser(Random ids) {
        // Reserve a range outside the continuous generator's user population.
        return 9_000_000L + ids.nextInt(900_000);
    }
}
