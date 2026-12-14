package io.pageview.common.traffic;

import io.pageview.common.Settings;

import java.io.Serializable;
import java.math.BigDecimal;

/**
 * Validated live traffic inputs, shared by Compose and the AWS workflow. Percentages are entered as percentages:
 * {@code 0.1} means one in a thousand.
 *
 * <table>
 *   <caption>Inputs</caption>
 *   <tr><th>Setting</th><th>Default</th><th>Rule</th></tr>
 *   <tr><td>TPS</td><td>1</td><td>whole logical visits per second, 1..{@value #MAX_TPS}</td></tr>
 *   <tr><td>LATE_PERCENT</td><td>0.1</td><td>0..100, finite, at most three decimals</td></tr>
 *   <tr><td>LATE_DELAY_MINUTES</td><td>2</td><td>whole minutes, 1..{@value #MAX_DELAY_MINUTES}</td></tr>
 *   <tr><td>DUPLICATE_PERCENT</td><td>0.1</td><td>0..100, finite, at most three decimals</td></tr>
 *   <tr><td>SEED</td><td>1</td><td>payload choices; ids also depend on a per-run salt kept in state</td></tr>
 * </table>
 *
 * <p>The tested envelope keeps one shard far below its 1,000 records and 1 MiB per second write limits and bounds
 * the delayed-visit queue held in checkpointed state.
 */
public record TrafficConfig(int tps, double latePercent, int lateDelayMinutes, double duplicatePercent, long seed)
        implements Serializable {

    public static final int MAX_TPS = 50;
    public static final int MAX_DELAY_MINUTES = 30;
    /** Largest expected delayed queue: deliveries per second × late share × delay. */
    public static final long MAX_PENDING_DELAYED = 20_000;

    public TrafficConfig {
        if (tps < 1 || tps > MAX_TPS) {
            throw new IllegalArgumentException("TPS must be a whole number from 1 to " + MAX_TPS + ", got " + tps);
        }
        checkPercent("LATE_PERCENT", latePercent);
        checkPercent("DUPLICATE_PERCENT", duplicatePercent);
        if (lateDelayMinutes < 1 || lateDelayMinutes > MAX_DELAY_MINUTES) {
            throw new IllegalArgumentException("LATE_DELAY_MINUTES must be a whole number from 1 to "
                    + MAX_DELAY_MINUTES + ", got " + lateDelayMinutes);
        }
        // Fields are assigned after a compact constructor body, so compute from the parameters.
        long pendingEstimate = pending(tps, latePercent, lateDelayMinutes, duplicatePercent);
        if (pendingEstimate > MAX_PENDING_DELAYED) {
            throw new IllegalArgumentException("These traffic settings would hold about "
                    + pendingEstimate + " delayed visits, above the tested " + MAX_PENDING_DELAYED);
        }
    }

    public static TrafficConfig from(Settings s) {
        return new TrafficConfig(
                wholeNumber(s.get("tps", "1"), "TPS"),
                percent(s.get("late.percent", "0.1"), "LATE_PERCENT"),
                wholeNumber(s.get("late.delay.minutes", "2"), "LATE_DELAY_MINUTES"),
                percent(s.get("duplicate.percent", "0.1"), "DUPLICATE_PERCENT"),
                Long.parseLong(s.get("seed", "1")));
    }

    public long expectedPendingDelayed() {
        return pending(tps, latePercent, lateDelayMinutes, duplicatePercent);
    }

    private static long pending(int tps, double latePercent, int delayMinutes, double duplicatePercent) {
        BigDecimal lateShare = BigDecimal.valueOf(latePercent).movePointLeft(2);
        BigDecimal copies = BigDecimal.ONE.add(BigDecimal.valueOf(duplicatePercent).movePointLeft(2));
        return BigDecimal.valueOf(tps * delayMinutes * 60L).multiply(lateShare).multiply(copies)
                .setScale(0, java.math.RoundingMode.CEILING).longValueExact();
    }

    /** Business deliveries per second including duplicates; progress records come on top. */
    public double expectedDeliveriesPerSecond() {
        return tps * (1 + duplicatePercent / 100.0);
    }

    static int wholeNumber(String raw, String name) {
        if (raw == null || !raw.strip().matches("\\d{1,6}")) {
            throw new IllegalArgumentException(name + " must be a whole number, got " + raw);
        }
        return Integer.parseInt(raw.strip());
    }

    static double percent(String raw, String name) {
        BigDecimal v;
        try {
            v = new BigDecimal(raw.strip());
        } catch (RuntimeException e) {
            throw new IllegalArgumentException(name + " must be a number from 0 to 100, got " + raw);
        }
        if (v.scale() > 3) {
            throw new IllegalArgumentException(name + " allows at most three decimals, got " + raw);
        }
        double d = v.doubleValue();
        checkPercent(name, d);
        return d;
    }

    private static void checkPercent(String name, double v) {
        if (!Double.isFinite(v) || v < 0 || v > 100) {
            throw new IllegalArgumentException(name + " must be from 0 to 100, got " + v);
        }
    }
}
